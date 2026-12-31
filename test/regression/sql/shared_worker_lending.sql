-- A request of the shared worker lends its backend several arena pages when
-- the overflow has room: one when a scan opens, then twice as many each time
-- the scan comes back, within the session's part of the overflow. The worker
-- runs here with 64 pages, 56 of them overflow, 7 for the scans of a session.

CREATE TABLE swl_lake (id int, v text) USING ducklake;
INSERT INTO swl_lake VALUES (1, 'one'), (2, 'two'), (3, 'three');

-- True once the worker serves nothing and every arena page is free again.
CREATE FUNCTION swl_pages_free() RETURNS bool LANGUAGE plpgsql AS $$
BEGIN
    FOR i IN 1..1000 LOOP
        IF (SELECT active_sessions = 0 AND free_arena_pages = arena_pages FROM ducklake.worker_stats()) THEN
            RETURN true;
        END IF;
        PERFORM pg_sleep(0.01);
    END LOOP;
    RETURN false;
END $$;

-- Restarts the worker until it runs with an arena of `pages` pages.
CREATE PROCEDURE swl_restart_worker(pages int) LANGUAGE plpgsql AS $$
BEGIN
    FOR i IN 1..100 LOOP
        PERFORM pg_terminate_backend(worker_pid) FROM ducklake.worker_stats();
        WHILE EXISTS (SELECT 1 FROM ducklake.worker_stats() WHERE worker_pid IS NOT NULL) LOOP
            PERFORM pg_sleep(0.01);
        END LOOP;
        PERFORM count(*) FROM swl_lake;
        IF (SELECT arena_pages FROM ducklake.worker_stats()) = pages THEN
            RETURN;
        END IF;
        PERFORM pg_sleep(0.1);
    END LOOP;
    RAISE EXCEPTION 'the shared worker did not start with % arena pages', pages;
END $$;

-- Requests that lent pages and pages lent since swl_mark().
CREATE TABLE swl_marks (page_requests bigint, lent_pages bigint);
CREATE PROCEDURE swl_mark() LANGUAGE sql AS $$
    DELETE FROM swl_marks;
    INSERT INTO swl_marks SELECT page_requests, lent_pages FROM ducklake.worker_stats();
$$;
CREATE VIEW swl_lent AS
    SELECT s.page_requests - m.page_requests AS requests, s.lent_pages - m.lent_pages AS pages
    FROM ducklake.worker_stats() s, swl_marks m;

ALTER SYSTEM SET ducklake.worker_arena_pages = 64;
SELECT pg_reload_conf();
CALL swl_restart_worker(64);

CREATE TABLE swl_heap (id int PRIMARY KEY, grp int, t text);
INSERT INTO swl_heap SELECT g, g % 7, repeat('row ' || g, 10) FROM generate_series(1, 60000) g;

-- A heap scan of many pages, against what PostgreSQL computes alone: most
-- requests lend several pages, and every page is written.
SELECT count(*), sum(id), sum(length(t)), md5(string_agg(t, '' ORDER BY id)) FROM swl_heap;
CALL swl_mark();
SELECT count(*), sum(h.id), sum(length(h.t)), md5(string_agg(h.t, '' ORDER BY h.id))
FROM swl_heap h, swl_lake l WHERE l.id = 1;
SELECT requests > 10 AS many_requests, pages > 3 * requests AS several_pages_each FROM swl_lent;
-- Blocking operators over the scan, and scans that interleave on the session's requests.
SELECT h.id, length(h.t) FROM swl_heap h, swl_lake l WHERE l.id = 1 ORDER BY h.t DESC, h.id LIMIT 3;
SELECT count(*), sum(a.id), sum(length(b.t)) FROM swl_heap a JOIN swl_heap b ON b.id = a.id + 1, swl_lake l
WHERE l.id = 1;
SELECT src, count(*), sum(id) FROM (
    SELECT 'all' AS src, h.id FROM swl_heap h JOIN swl_lake l ON l.id = 1
    UNION ALL
    SELECT 'some', h.id FROM swl_heap h JOIN swl_lake l ON l.id = 2 WHERE h.grp < 3
    UNION ALL
    SELECT 'few', h.id FROM swl_heap h JOIN swl_lake l ON l.id = 3 WHERE h.id % 100 = 0
) u GROUP BY src ORDER BY src;
-- A scan and a result of many pages at once.
DO $$
DECLARE
    r record;
    n bigint := 0;
    total bigint := 0;
    bytes bigint := 0;
BEGIN
    FOR r IN SELECT h.id, h.t FROM swl_heap h, swl_lake l WHERE l.id = 1 LOOP
        n := n + 1;
        total := total + r.id;
        bytes := bytes + length(r.t);
    END LOOP;
    RAISE NOTICE 'rows %, sum %, bytes %', n, total, bytes;
END $$;
SELECT swl_pages_free();

-- Rows that take several pages each, and nested rows, which travel serialized over the lent pages.
CREATE TABLE swl_wide (id int, big text, nums int[]);
INSERT INTO swl_wide
SELECT g, repeat(chr(64 + g % 26), CASE WHEN g % 10 = 0 THEN 400000 ELSE 100 END),
       (SELECT array_agg(x) FROM generate_series(1, 100 + g) x)
FROM generate_series(1, 60) g;
SELECT count(*), sum(length(big)), sum(cardinality(nums)), md5(string_agg(md5(big), '' ORDER BY id)) FROM swl_wide;
SELECT count(*), sum(length(w.big)), sum(array_length(w.nums, 1)), md5(string_agg(md5(w.big), '' ORDER BY w.id))
FROM swl_wide w, swl_lake l WHERE l.id = 1;
-- Rows the worker reads for DuckLake itself: inlined rows.
CREATE TABLE swl_inlined (id int, t text) USING ducklake;
INSERT INTO swl_inlined SELECT g, repeat('inlined ' || g, 20) FROM generate_series(1, 20000) g;
SELECT count(*), sum(id), sum(length(t)) FROM swl_inlined;
SELECT swl_pages_free();

-- A scan that a LIMIT ends early reads the page it opened with and no more:
-- the policy counts the rows the backend read.
CREATE SEQUENCE swl_rows_read;
CREATE FUNCTION swl_count(int) RETURNS bool LANGUAGE sql AS $$ SELECT nextval('swl_rows_read') > 0 $$;
CREATE FUNCTION swl_fail_at(int, int) RETURNS bool LANGUAGE plpgsql AS $$
BEGIN
    IF $1 = $2 THEN
        RAISE EXCEPTION 'row % is not readable', $1;
    END IF;
    RETURN true;
END $$;
CREATE FUNCTION swl_slow(int) RETURNS bool LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(0.02); RETURN true; END $$;
CREATE TABLE swl_counted (id int, t text);
INSERT INTO swl_counted SELECT g, 'counted ' || g FROM generate_series(1, 40000) g;
ALTER TABLE swl_counted ENABLE ROW LEVEL SECURITY;
CREATE POLICY swl_count_policy ON swl_counted USING (swl_count(id));
CREATE TABLE swl_guarded (id int, t text);
INSERT INTO swl_guarded SELECT g, 'guarded ' || g FROM generate_series(1, 40000) g;
ALTER TABLE swl_guarded ENABLE ROW LEVEL SECURITY;
CREATE POLICY swl_fail_policy ON swl_guarded USING (swl_fail_at(id, 30000));
CREATE TABLE swl_slow_rows (id int);
INSERT INTO swl_slow_rows SELECT generate_series(1, 200);
ALTER TABLE swl_slow_rows ENABLE ROW LEVEL SECURITY;
CREATE POLICY swl_slow_policy ON swl_slow_rows USING (swl_slow(id));
CREATE USER swl_user IN ROLE ducklake_reader;
GRANT ALL ON ALL TABLES IN SCHEMA ducklake TO swl_user;
GRANT ALL ON ALL SEQUENCES IN SCHEMA ducklake TO swl_user;
GRANT SELECT ON swl_lake, swl_heap, swl_counted, swl_guarded, swl_slow_rows TO swl_user;
GRANT USAGE ON SEQUENCE swl_rows_read TO swl_user;
SET ROLE swl_user;
SELECT c.id, c.t FROM swl_counted c, swl_lake l WHERE l.id = 1 LIMIT 3;
RESET ROLE;
SELECT last_value BETWEEN 3 AND 2048 AS one_page_read FROM swl_rows_read;
SET ROLE swl_user;
SELECT count(*), sum(c.id) FROM swl_counted c, swl_lake l WHERE l.id = 1;
RESET ROLE;
SELECT last_value > 40000 AS all_rows_read FROM swl_rows_read;

-- The backend's scan fails in a request that lent several pages. A query that
-- needs no row past the pages written before the failure does not fail.
SET ROLE swl_user;
SELECT count(*), sum(id) FROM (SELECT g.id FROM swl_guarded g, swl_lake l WHERE l.id = 1 LIMIT 20000) q;
DO $$
DECLARE
    got int;
BEGIN
    FOR n IN 20000..28600 BY 200 LOOP
        SELECT count(*) INTO got FROM (SELECT g.id FROM swl_guarded g, swl_lake l WHERE l.id = 1 LIMIT n) q;
        IF got <> n THEN
            RAISE EXCEPTION 'LIMIT % returned % rows', n, got;
        END IF;
    END LOOP;
END $$;
SELECT count(*), sum(g.id) FROM swl_guarded g, swl_lake l WHERE l.id = 1;
SELECT count(*), sum(length(g.t)) FROM swl_guarded g JOIN swl_heap h USING (id), swl_lake l WHERE l.id = 1;
-- A timeout while the backend writes the pages of a request.
BEGIN;
SET LOCAL statement_timeout = '300ms';
SELECT count(*), sum(r.id) FROM swl_slow_rows r, swl_lake l WHERE l.id = 1;
ROLLBACK;
RESET ROLE;
-- A timeout while the worker is busy between two requests of its scans.
SET statement_timeout = '300ms';
SELECT count(*) FROM swl_heap a, swl_heap b, swl_lake l WHERE l.id = 1 AND a.t < b.t;
RESET statement_timeout;
SELECT swl_pages_free();
-- A cursor closed, and one rolled back, while its scan has read pages ahead.
BEGIN;
DECLARE swl_c CURSOR FOR SELECT h.id, h.t FROM swl_heap h, swl_lake l WHERE l.id = 1;
FETCH 2 FROM swl_c;
MOVE 9000 FROM swl_c;
SELECT free_arena_pages < arena_pages AS pages_in_use FROM ducklake.worker_stats();
CLOSE swl_c;
DECLARE swl_d CURSOR FOR SELECT w.id, length(w.big) FROM swl_wide w, swl_lake l WHERE l.id = 1;
FETCH 2 FROM swl_d;
ROLLBACK;
SELECT swl_pages_free();
-- The worker exits while a scan has read pages ahead.
BEGIN;
DECLARE swl_c CURSOR FOR SELECT h.id, h.t FROM swl_heap h, swl_lake l WHERE l.id = 1;
MOVE 9000 FROM swl_c;
DO $$
BEGIN
    PERFORM pg_terminate_backend(worker_pid) FROM ducklake.worker_stats();
    WHILE EXISTS (SELECT 1 FROM ducklake.worker_stats() WHERE worker_pid IS NOT NULL) LOOP
        PERFORM pg_sleep(0.01);
    END LOOP;
END $$;
MOVE 60000 FROM swl_c;
ROLLBACK;
SELECT count(*), sum(h.id) FROM swl_heap h, swl_lake l WHERE l.id = 1;
SELECT swl_pages_free();

-- An arena without overflow lends one page per request.
ALTER SYSTEM SET ducklake.worker_arena_pages = 8;
SELECT pg_reload_conf();
CALL swl_restart_worker(8);
CALL swl_mark();
SELECT count(*), sum(h.id), sum(length(h.t)) FROM swl_heap h, swl_lake l WHERE l.id = 1;
SELECT requests > 10 AS many_requests, pages = requests AS one_page_each FROM swl_lent;
SELECT swl_pages_free();
ALTER SYSTEM RESET ducklake.worker_arena_pages;
SELECT pg_reload_conf();
CALL swl_restart_worker(16);

DROP VIEW swl_lent;
DROP TABLE swl_marks, swl_slow_rows, swl_guarded, swl_counted, swl_wide, swl_heap, swl_inlined, swl_lake;
DROP FUNCTION swl_fail_at(int, int), swl_slow(int), swl_count(int), swl_pages_free();
DROP PROCEDURE swl_restart_worker(int), swl_mark();
DROP SEQUENCE swl_rows_read;
DROP OWNED BY swl_user;
DROP USER swl_user;
