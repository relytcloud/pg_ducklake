-- The shared worker reads PostgreSQL tables batch by batch through a cursor
-- that the dispatching backend keeps open for the scan.
-- A handful of rows per batch.
SET ducklake.worker_scan_batch_size = '1kB';

CREATE TABLE sws_lake (id int, v text) USING ducklake;
INSERT INTO sws_lake VALUES (1, 'one'), (2, 'two'), (3, 'three');
CREATE TABLE sws_heap (id int PRIMARY KEY, grp int, t text);
INSERT INTO sws_heap SELECT g, g % 7, 'row ' || g FROM generate_series(1, 5000) g;
CREATE TABLE sws_other (id int, w text);
INSERT INTO sws_other SELECT g, repeat('w', g % 50) FROM generate_series(1, 3000) g;

-- Scans of many batches, with and without pushed-down projection, filters and count.
SELECT count(*), sum(h.id), min(h.t), max(h.t) FROM sws_heap h, sws_lake l WHERE l.id = 1;
SELECT count(*) FROM sws_heap h, sws_lake l WHERE l.id = 1;
SELECT count(*), sum(h.id) FROM sws_heap h, sws_lake l WHERE l.id = 1 AND h.grp = 3 AND h.t LIKE 'row 1%';
SELECT h.grp, count(*), sum(length(o.w)) FROM sws_heap h JOIN sws_other o USING (id) JOIN sws_lake l ON l.id = 1
GROUP BY h.grp ORDER BY h.grp;

-- Several scans in one query fetch their batches in turn.
SELECT count(*), sum(a.id), sum(b.id) FROM sws_heap a JOIN sws_heap b ON b.id = a.id + 1, sws_lake l WHERE l.id = 1;
SELECT count(*), sum(length(o.w)), sum(b.grp)
FROM sws_heap a JOIN sws_heap b ON b.id = a.id + 2500 JOIN sws_other o ON o.id = a.id JOIN sws_lake l ON l.id = a.grp;
SELECT src, count(*), sum(id) FROM (
    SELECT 'heap' AS src, h.id FROM sws_heap h JOIN sws_lake l ON l.id = 1
    UNION ALL
    SELECT 'other', o.id FROM sws_other o JOIN sws_lake l ON l.id = 2
    UNION ALL
    SELECT 'heap again', h.id FROM sws_heap h JOIN sws_lake l ON l.id = 3 WHERE h.grp < 2
) u GROUP BY src ORDER BY src;

-- An index-ordered Top-N still runs in PostgreSQL.
SELECT h.id, l.v FROM (SELECT id FROM sws_heap ORDER BY id DESC LIMIT 3) h JOIN sws_lake l ON l.id = h.id - 4997
ORDER BY 1;

-- A row larger than a batch travels alone, also with the default batch size.
CREATE TABLE sws_wide (id int, big text);
INSERT INTO sws_wide SELECT g, repeat(chr(64 + g), CASE WHEN g = 3 THEN 6000000 ELSE g * 100 END)
FROM generate_series(1, 6) g;
SELECT w.id, length(w.big), md5(w.big) = md5(repeat(chr(64 + w.id), length(w.big))) AS intact
FROM sws_wide w, sws_lake l WHERE l.id = 1 ORDER BY w.id;
RESET ducklake.worker_scan_batch_size;
SELECT count(*), sum(length(w.big)) FROM sws_wide w, sws_lake l WHERE l.id = 1;
SELECT count(*), sum(h.id) FROM sws_heap h, sws_lake l WHERE l.id = 1;
SET ducklake.worker_scan_batch_size = '1kB';

-- A scan sees the uncommitted changes of its transaction; its cursor is gone when its statement ends.
BEGIN;
INSERT INTO sws_heap SELECT g, 0, 'new ' || g FROM generate_series(5001, 5100) g;
DELETE FROM sws_heap WHERE id <= 50;
UPDATE sws_heap SET t = 'changed' WHERE id = 5000;
SELECT count(*), min(h.id), max(h.id), max(h.t) FILTER (WHERE h.id = 5000) FROM sws_heap h, sws_lake l WHERE l.id = 1;
SELECT count(*) FROM pg_cursors;
ROLLBACK;

-- A LIMIT stops the scan early: the row that fails is never read.
CREATE TABLE sws_guarded (id int, t text);
INSERT INTO sws_guarded SELECT g, 'guarded ' || g FROM generate_series(1, 3000) g;
ALTER TABLE sws_guarded ENABLE ROW LEVEL SECURITY;
CREATE POLICY sws_policy ON sws_guarded USING (1000000 / (id - 2000) <> 0);
CREATE USER sws_user IN ROLE ducklake_reader;
GRANT ALL ON ALL TABLES IN SCHEMA ducklake TO sws_user;
GRANT ALL ON ALL SEQUENCES IN SCHEMA ducklake TO sws_user;
GRANT SELECT ON sws_lake, sws_heap, sws_guarded TO sws_user;
SELECT count(*) FROM sws_guarded g, sws_lake l WHERE l.id = 1;
SET ROLE sws_user;
BEGIN;
SELECT g.id, g.t FROM sws_guarded g, sws_lake l WHERE l.id = 1 LIMIT 3;
SELECT count(*) FROM pg_cursors;
COMMIT;

-- An error of the backend's query in a later batch fails the statement; the transaction can go on.
SELECT count(*) FROM sws_guarded g, sws_lake l WHERE l.id = 1;
BEGIN;
SAVEPOINT s;
SELECT sum(g.id) FROM sws_guarded g JOIN sws_heap h USING (id), sws_lake l WHERE l.id = 1;
ROLLBACK TO s;
SELECT count(*) FROM pg_cursors;
SELECT count(*) FROM sws_guarded g, sws_lake l WHERE l.id = 1 AND g.id < 2000;
COMMIT;
RESET ROLE;

-- A cursor over a dispatched query: its scans keep their snapshot and their place between statements.
BEGIN;
DECLARE sws_c CURSOR FOR SELECT h.id, h.t FROM sws_heap h, sws_lake l WHERE l.id = 1;
FETCH 3 FROM sws_c;
DECLARE sws_d CURSOR FOR SELECT w.id, length(w.big) FROM sws_wide w, sws_lake l WHERE l.id = 1;
FETCH 1 FROM sws_d;
INSERT INTO sws_heap VALUES (6000, 0, 'late');
INSERT INTO sws_wide VALUES (7, 'late');
SELECT count(*), max(h.id) FROM sws_heap h, sws_lake l WHERE l.id = 2;
SELECT count(*), sum(length(o.w)) FROM sws_other o, sws_lake l WHERE l.id = 3;
FETCH 3 FROM sws_c;
FETCH 2 FROM sws_d;
FETCH 2 FROM sws_c;
FETCH ALL FROM sws_d;
CLOSE sws_c;
CLOSE sws_d;
ROLLBACK;

-- Two cursors opened before either is read: each one's metadata and inlined rows are asked of its own
-- session, whichever cursor the backend reads. The timeout turns a misrouted request into an error.
BEGIN;
SET LOCAL statement_timeout = '60s';
DECLARE sws_c CURSOR FOR SELECT l.id, l.v FROM sws_lake l ORDER BY l.id;
DECLARE sws_d CURSOR FOR SELECT h.id, l.v FROM sws_heap h JOIN sws_lake l ON l.id = h.id ORDER BY h.id;
FETCH 1 FROM sws_c;
FETCH 2 FROM sws_d;
DECLARE sws_e CURSOR FOR SELECT count(*) FROM sws_lake;
FETCH ALL FROM sws_c;
CLOSE sws_d;
FETCH ALL FROM sws_e;
COMMIT;

-- A result much larger than what the worker buffers: the scan waits with its cursor open while the backend
-- does not read the result, and its batches alternate with the result's pages while it does.
DO $$
DECLARE
    c CURSOR FOR SELECT h.id, repeat(h.t, 1000) AS pad FROM sws_heap h, sws_lake l WHERE l.id = 1;
    r record;
    n bigint;
    seen bigint := 1;
    bytes bigint;
BEGIN
    OPEN c;
    FETCH c INTO r;
    RAISE NOTICE 'first row: %', r.id;
    SELECT count(*) INTO n FROM pg_cursors WHERE statement LIKE 'SELECT "id"%';
    RAISE NOTICE 'scans open after the first row: %', n;
    INSERT INTO sws_heap VALUES (6000, 0, 'late');
    SELECT count(*) INTO n FROM sws_heap h, sws_lake l WHERE l.id = 2;
    RAISE NOTICE 'rows another statement sees: %', n;
    bytes := length(r.pad);
    LOOP
        FETCH c INTO r;
        EXIT WHEN NOT FOUND;
        seen := seen + 1;
        bytes := bytes + length(r.pad);
    END LOOP;
    RAISE NOTICE 'rows of the cursor: %, % bytes', seen, bytes;
    SELECT count(*) INTO n FROM pg_cursors WHERE statement LIKE 'SELECT "id"%';
    RAISE NOTICE 'scans open after the last row: %', n;
    CLOSE c;

    -- The scan of a cursor closed early is closed by the next statement the worker runs.
    OPEN c;
    FETCH c INTO r;
    CLOSE c;
    SELECT count(*) INTO n FROM pg_cursors WHERE statement LIKE 'SELECT "id"%';
    RAISE NOTICE 'scans open after an early close: %', n;
    SELECT count(*) INTO n FROM sws_lake;
    SELECT count(*) INTO n FROM pg_cursors WHERE statement LIKE 'SELECT "id"%';
    RAISE NOTICE 'scans open after the next statement: %', n;
    DELETE FROM sws_heap WHERE id = 6000;
END $$;

-- A statement timeout while the worker is busy between two batches of a scan.
SET statement_timeout = '300ms';
SELECT count(*) FROM sws_heap a, sws_heap b, sws_heap c, sws_lake l WHERE l.id = 1;
RESET statement_timeout;
-- And while the backend reads a batch.
CREATE FUNCTION sws_slow(int) RETURNS bool LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(0.02); RETURN true; END $$;
CREATE TABLE sws_slow_rows (id int);
INSERT INTO sws_slow_rows SELECT generate_series(1, 200);
ALTER TABLE sws_slow_rows ENABLE ROW LEVEL SECURITY;
CREATE POLICY sws_slow_policy ON sws_slow_rows USING (sws_slow(id));
GRANT SELECT ON sws_slow_rows TO sws_user;
SET ROLE sws_user;
BEGIN;
SAVEPOINT s;
SET LOCAL statement_timeout = '300ms';
SELECT count(*), sum(r.id) FROM sws_slow_rows r, sws_lake l WHERE l.id = 1;
ROLLBACK TO s;
SELECT count(*) FROM pg_cursors;
SELECT count(*) FROM sws_heap h, sws_lake l WHERE l.id = 1;
COMMIT;
RESET ROLE;
-- The worker lets go of the cancelled queries.
DO $$
BEGIN
    FOR i IN 1..1000 LOOP
        IF (SELECT active_sessions FROM ducklake.worker_stats()) = 0 THEN
            RETURN;
        END IF;
        PERFORM pg_sleep(0.01);
    END LOOP;
    RAISE EXCEPTION 'the shared worker still serves a cancelled query';
END $$;
SELECT count(*), sum(h.id) FROM sws_heap h, sws_lake l WHERE l.id = 1;

DROP TABLE sws_slow_rows, sws_guarded, sws_wide, sws_other, sws_heap, sws_lake;
DROP FUNCTION sws_slow(int);
DROP OWNED BY sws_user;
DROP USER sws_user;
RESET ducklake.worker_scan_batch_size;
