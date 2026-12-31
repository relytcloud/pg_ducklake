-- Rows cross between a backend and the shared worker in arena pages only, in
-- both directions. The test arena has 16 pages of 64kB.

-- True once the worker serves nothing and every arena page is free again.
CREATE FUNCTION swp_pages_free() RETURNS bool LANGUAGE plpgsql AS $$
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
CREATE PROCEDURE swp_restart_worker(pages int) LANGUAGE plpgsql AS $$
BEGIN
    FOR i IN 1..100 LOOP
        PERFORM pg_terminate_backend(worker_pid) FROM ducklake.worker_stats();
        WHILE EXISTS (SELECT 1 FROM ducklake.worker_stats() WHERE worker_pid IS NOT NULL) LOOP
            PERFORM pg_sleep(0.01);
        END LOOP;
        PERFORM count(*) FROM swp_lake;
        IF (SELECT arena_pages FROM ducklake.worker_stats()) = pages THEN
            RETURN;
        END IF;
        PERFORM pg_sleep(0.1);
    END LOOP;
    RAISE EXCEPTION 'the shared worker did not start with % arena pages', pages;
END $$;

CREATE TABLE swp_lake (id int, v text) USING ducklake;
INSERT INTO swp_lake VALUES (1, 'one'), (2, 'two'), (3, 'three');
CREATE TABLE swp_heap (id int PRIMARY KEY, grp int, t text);
INSERT INTO swp_heap SELECT g, g % 7, repeat('row ' || g, 10) FROM generate_series(1, 30000) g;
SELECT arena_pages FROM ducklake.worker_stats();

-- A heap scan of many pages, against what PostgreSQL computes alone.
SELECT count(*), sum(id), sum(length(t)), md5(string_agg(t, '' ORDER BY id)) FROM swp_heap;
SELECT count(*), sum(h.id), sum(length(h.t)), md5(string_agg(h.t, '' ORDER BY h.id))
FROM swp_heap h, swp_lake l WHERE l.id = 1;
-- A self-join and interleaved scans: each scan reads its own pages.
SELECT count(*), sum(a.id), sum(length(b.t)) FROM swp_heap a JOIN swp_heap b ON b.id = a.id + 1, swp_lake l
WHERE l.id = 1;
SELECT src, count(*), sum(id) FROM (
    SELECT 'all' AS src, h.id FROM swp_heap h JOIN swp_lake l ON l.id = 1
    UNION ALL
    SELECT 'some', h.id FROM swp_heap h JOIN swp_lake l ON l.id = 2 WHERE h.grp < 3
    UNION ALL
    SELECT 'few', h.id FROM swp_heap h JOIN swp_lake l ON l.id = 3 WHERE h.id % 100 = 0
) u GROUP BY src ORDER BY src;
-- A scan and a result of many pages at once.
DO $$
DECLARE
    r record;
    n bigint := 0;
    total bigint := 0;
    bytes bigint := 0;
BEGIN
    FOR r IN SELECT h.id, h.t FROM swp_heap h, swp_lake l WHERE l.id = 1 LOOP
        n := n + 1;
        total := total + r.id;
        bytes := bytes + length(r.t);
    END LOOP;
    RAISE NOTICE 'rows %, sum %, bytes %', n, total, bytes;
END $$;
SELECT swp_pages_free();

-- Nested types, from the backend to the worker and back.
CREATE TABLE swp_nested (id int, nums int[], tags text[], big_nums int[]);
INSERT INTO swp_nested
SELECT g, ARRAY[g, g + 1, NULL], ARRAY['tag ' || g, NULL, repeat('t', g % 40)],
       (SELECT array_agg(x) FROM generate_series(1, 200 + g % 50) x)
FROM generate_series(1, 4000) g;
SELECT count(*), sum(nums[1] + nums[2]), sum(cardinality(big_nums)), sum(length(tags[3])) FROM swp_nested;
SELECT count(*), sum(n.nums[1] + n.nums[2]), sum(array_length(n.big_nums, 1)), sum(length(n.tags[3]))
FROM swp_nested n, swp_lake l WHERE l.id = 1;
SELECT n.id, n.nums, n.tags, n.big_nums[1:3] FROM swp_nested n JOIN swp_lake l ON l.id = n.id ORDER BY n.id;
DO $$
DECLARE
    r record;
    n bigint := 0;
    elements bigint := 0;
BEGIN
    FOR r IN SELECT s.id, s.nums, s.tags, s.big_nums FROM swp_nested s, swp_lake l WHERE l.id = 1 LOOP
        n := n + 1;
        elements := elements + cardinality(r.big_nums) + cardinality(r.tags) + cardinality(r.nums);
    END LOOP;
    RAISE NOTICE 'nested rows %, elements %', n, elements;
END $$;
-- Nested values that DuckDB builds.
SELECT l.id, ARRAY[l.id, l.id * 2] AS nums, ARRAY[l.v, NULL, upper(l.v)] AS texts FROM swp_lake l ORDER BY l.id;
SELECT swp_pages_free();

-- Values larger than a page, and larger than the whole arena, in both directions.
CREATE TABLE swp_wide (id int, big text, parts text[]);
INSERT INTO swp_wide
SELECT g, repeat(chr(64 + g), CASE g WHEN 2 THEN 3000000 WHEN 4 THEN 200000 ELSE g * 10 END),
       CASE g WHEN 5 THEN ARRAY[repeat('p', 500000), 'small'] ELSE ARRAY['p' || g] END
FROM generate_series(1, 6) g;
SELECT w.id, length(w.big), md5(w.big) = md5(repeat(chr(64 + w.id), length(w.big))) AS intact,
       array_length(w.parts, 1), length(w.parts[1])
FROM swp_wide w, swp_lake l WHERE l.id = 1 ORDER BY w.id;
DO $$
DECLARE
    r record;
BEGIN
    FOR r IN SELECT w.id, w.big, w.parts FROM swp_wide w, swp_lake l WHERE l.id = 1 ORDER BY w.id LOOP
        RAISE NOTICE 'id %: % bytes, intact %, parts % of % bytes', r.id, length(r.big),
            md5(r.big) = md5(repeat(chr(64 + r.id), length(r.big))), cardinality(r.parts), length(r.parts[1]);
    END LOOP;
    FOR r IN SELECT l.id, repeat(l.v, 500000) AS big FROM swp_lake l ORDER BY l.id LOOP
        RAISE NOTICE 'id %: % bytes built by the worker, intact %', r.id, length(r.big),
            r.big = repeat(CASE r.id WHEN 1 THEN 'one' WHEN 2 THEN 'two' ELSE 'three' END, 500000);
    END LOOP;
END $$;
SELECT swp_pages_free();

-- Rows the worker reads for DuckLake itself take the same path: inlined rows and metadata.
CREATE TABLE swp_inlined (id int, t text) USING ducklake;
INSERT INTO swp_inlined SELECT g, repeat('inlined ' || g, 20) FROM generate_series(1, 5000) g;
SELECT count(*), sum(id), sum(length(t)) FROM swp_inlined;
SELECT count(*) > 0 AS has_snapshots FROM ducklake.snapshots();
SELECT swp_pages_free();

-- A statement that fails or is cancelled in the middle of a scan gives its pages back.
CREATE FUNCTION swp_fail_at(int, int) RETURNS bool LANGUAGE plpgsql AS $$
BEGIN
    IF $1 = $2 THEN
        RAISE EXCEPTION 'row % is not readable', $1;
    END IF;
    RETURN true;
END $$;
CREATE FUNCTION swp_slow(int) RETURNS bool LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(0.02); RETURN true; END $$;
CREATE TABLE swp_guarded (id int, t text);
INSERT INTO swp_guarded SELECT g, repeat('guarded ' || g, 10) FROM generate_series(1, 20000) g;
ALTER TABLE swp_guarded ENABLE ROW LEVEL SECURITY;
CREATE POLICY swp_fail_policy ON swp_guarded USING (swp_fail_at(id, 15000));
CREATE TABLE swp_slow_rows (id int);
INSERT INTO swp_slow_rows SELECT generate_series(1, 200);
ALTER TABLE swp_slow_rows ENABLE ROW LEVEL SECURITY;
CREATE POLICY swp_slow_policy ON swp_slow_rows USING (swp_slow(id));
CREATE USER swp_user IN ROLE ducklake_reader;
GRANT ALL ON ALL TABLES IN SCHEMA ducklake TO swp_user;
GRANT ALL ON ALL SEQUENCES IN SCHEMA ducklake TO swp_user;
GRANT SELECT ON swp_lake, swp_heap, swp_guarded, swp_slow_rows TO swp_user;
SET ROLE swp_user;
-- The backend's scan fails after many pages.
SELECT g.id, g.t FROM swp_guarded g, swp_lake l WHERE l.id = 1 ORDER BY g.id DESC LIMIT 1;
SELECT count(*), sum(length(g.t)) FROM swp_guarded g JOIN swp_heap h USING (id), swp_lake l WHERE l.id = 1;
-- A timeout while the backend writes a page.
BEGIN;
SET LOCAL statement_timeout = '300ms';
SELECT count(*), sum(r.id) FROM swp_slow_rows r, swp_lake l WHERE l.id = 1;
ROLLBACK;
RESET ROLE;
-- A timeout while the worker is busy between two pages of its scans.
SET statement_timeout = '300ms';
SELECT count(*) FROM swp_heap a, swp_heap b, swp_lake l WHERE l.id = 1 AND a.t < b.t;
RESET statement_timeout;
SELECT swp_pages_free();
-- A cursor closed, and one rolled back, while its backend holds a result page and its scan a page.
BEGIN;
DECLARE swp_c CURSOR FOR SELECT h.id, h.t FROM swp_heap h, swp_lake l WHERE l.id = 1;
FETCH 2 FROM swp_c;
SELECT free_arena_pages < arena_pages AS pages_in_use FROM ducklake.worker_stats();
CLOSE swp_c;
DECLARE swp_d CURSOR FOR SELECT n.id, n.nums FROM swp_nested n, swp_lake l WHERE l.id = 1;
FETCH 2 FROM swp_d;
ROLLBACK;
SELECT swp_pages_free();
SELECT count(*), sum(h.id) FROM swp_heap h, swp_lake l WHERE l.id = 1;

-- The worker exits while a backend holds its pages: the statement fails, the next one starts a new worker.
BEGIN;
DECLARE swp_c CURSOR FOR SELECT h.id, h.t FROM swp_heap h, swp_lake l WHERE l.id = 1;
FETCH 2 FROM swp_c;
DO $$
BEGIN
    PERFORM pg_terminate_backend(worker_pid) FROM ducklake.worker_stats();
    WHILE EXISTS (SELECT 1 FROM ducklake.worker_stats() WHERE worker_pid IS NOT NULL) LOOP
        PERFORM pg_sleep(0.01);
    END LOOP;
END $$;
FETCH 5000 FROM swp_c;
ROLLBACK;
SELECT count(*), sum(h.id) FROM swp_heap h, swp_lake l WHERE l.id = 1;
SELECT swp_pages_free();

-- An arena without overflow: every statement lives on its one reserved page,
-- for its result and for the rows of its scans at once, and still finishes.
ALTER SYSTEM SET ducklake.worker_arena_pages = 2;
SELECT pg_reload_conf();
CALL swp_restart_worker(2);
SELECT count(*), sum(h.id), sum(length(h.t)) FROM swp_heap h, swp_lake l WHERE l.id = 1;
SELECT count(*), sum(a.id), sum(length(b.t)) FROM swp_heap a JOIN swp_heap b ON b.id = a.id + 1, swp_lake l
WHERE l.id = 1;
DO $$
DECLARE
    r record;
    n bigint := 0;
    total bigint := 0;
    bytes bigint := 0;
BEGIN
    FOR r IN SELECT a.id, a.t, b.t AS u FROM swp_heap a JOIN swp_heap b ON b.id = a.id + 1, swp_lake l
             WHERE l.id = 1 LOOP
        n := n + 1;
        total := total + r.id;
        bytes := bytes + length(r.t) + length(r.u);
    END LOOP;
    RAISE NOTICE 'rows %, sum %, bytes %', n, total, bytes;
    FOR r IN SELECT w.id, w.big, w.parts FROM swp_wide w, swp_lake l WHERE l.id = 1 ORDER BY w.id LOOP
        RAISE NOTICE 'id %: % bytes, intact %, parts % of % bytes', r.id, length(r.big),
            md5(r.big) = md5(repeat(chr(64 + r.id), length(r.big))), cardinality(r.parts), length(r.parts[1]);
    END LOOP;
    n := 0;
    FOR r IN SELECT s.id, s.big_nums FROM swp_nested s, swp_lake l WHERE l.id = 1 LOOP
        n := n + cardinality(r.big_nums);
    END LOOP;
    RAISE NOTICE 'nested elements %', n;
END $$;
SELECT count(*), sum(id) FROM swp_inlined;
-- Two results open at once, each on its own page.
BEGIN;
DECLARE swp_c CURSOR FOR SELECT h.id FROM swp_heap h, swp_lake l WHERE l.id = 1;
FETCH 1 FROM swp_c;
SELECT count(*), sum(h.id) FROM swp_heap h, swp_lake l WHERE l.id = 2;
FETCH 1 FROM swp_c;
COMMIT;
SELECT swp_pages_free();
ALTER SYSTEM RESET ducklake.worker_arena_pages;
SELECT pg_reload_conf();
CALL swp_restart_worker(16);

DROP TABLE swp_slow_rows, swp_guarded, swp_wide, swp_nested, swp_heap, swp_inlined, swp_lake;
DROP FUNCTION swp_fail_at(int, int), swp_slow(int), swp_pages_free();
DROP PROCEDURE swp_restart_worker(int);
DROP OWNED BY swp_user;
DROP USER swp_user;
