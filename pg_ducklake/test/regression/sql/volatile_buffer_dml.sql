-- UPDATE, ALTER TABLE, savepoints and switching the buffer on and off for a
-- table with a volatile buffer

CREATE TABLE vd (id int, val varchar(10), n numeric(10,2) NOT NULL DEFAULT 7) USING ducklake
WITH (ducklake.volatile_buffer = true);
CREATE TABLE vd_src (id int, val text) USING ducklake;
INSERT INTO vd_src VALUES (1, 's1'), (5, 's5'), (5, 's5 again'), (9, 's9');
INSERT INTO vd SELECT g, 'v' || g, g FROM generate_series(1, 3) g;
CALL ducklake.flush_volatile_buffer('vd');
INSERT INTO vd SELECT g, 'v' || g, g FROM generate_series(4, 6) g;

-- UPDATE replaces rows in data files and in the buffer alike; new versions are buffered
UPDATE vd SET val = 'upd', n = n + 100 WHERE id IN (2, 5);
SELECT * FROM vd ORDER BY id;
SELECT ducklake.rowid() IS NULL AS buffered, id FROM vd ORDER BY id;
UPDATE vd SET id = id WHERE false;
-- A row matched by several join rows is updated once
UPDATE vd SET val = left(s.val, 2) FROM vd_src s WHERE s.id = vd.id;
SELECT * FROM vd ORDER BY id;
UPDATE vd SET n = (SELECT count(*) FROM vd_src) WHERE id = 3;
PREPARE vd_upd(int, text) AS UPDATE vd SET val = $2 WHERE id = $1;
EXECUTE vd_upd(1, 'p1');
EXECUTE vd_upd(6, 'p6');
CALL ducklake.flush_volatile_buffer('vd');
EXECUTE vd_upd(6, 'p6 again');
SELECT * FROM vd ORDER BY id;
BEGIN;
UPDATE vd SET val = 'gone';
SELECT DISTINCT val FROM vd;
ROLLBACK;
SELECT count(*) FROM vd WHERE val = 'gone';

-- Column constraints still apply
UPDATE vd SET val = 'longer than ten' WHERE id = 1;
UPDATE vd SET n = NULL WHERE id = 6;
UPDATE vd SET val = 'x' WHERE id = 1 RETURNING *;
EXPLAIN ANALYZE UPDATE vd SET val = 'x' WHERE id = 1;
CREATE FUNCTION vd_explain(query text) RETURNS SETOF text LANGUAGE plpgsql AS $$
DECLARE
    line text;
BEGIN
    FOR line IN EXECUTE 'EXPLAIN (COSTS OFF) ' || query LOOP
        IF line LIKE '%Custom Scan%' OR line LIKE '%Rows:%' THEN
            RETURN NEXT line;
        END IF;
    END LOOP;
END
$$;
SELECT vd_explain('UPDATE vd SET val = ''x'' WHERE id = 1');
DROP FUNCTION vd_explain;

-- Savepoints work while only the buffer is written
BEGIN;
INSERT INTO vd VALUES (10, 'kept');
SAVEPOINT s;
INSERT INTO vd VALUES (11, 'undone');
ROLLBACK TO s;
INSERT INTO vd VALUES (12, 'kept');
RELEASE s;
COMMIT;
SELECT id FROM vd WHERE id >= 10 ORDER BY id;

-- ALTER TABLE flushes the buffer, then the buffer follows the new columns
ALTER TABLE vd ADD COLUMN extra int;
INSERT INTO vd VALUES (20, 'twenty', 20, 200);
ALTER TABLE vd DROP COLUMN val;
INSERT INTO vd VALUES (21, 21, 210);
UPDATE vd SET extra = -1 WHERE id IN (3, 21);
ALTER TABLE vd RENAME COLUMN extra TO e2;
ALTER TABLE vd ALTER COLUMN e2 TYPE bigint;
ALTER TABLE vd ADD COLUMN note text;
INSERT INTO vd (id, note) VALUES (22, 'note');
UPDATE vd SET note = 'n' || id WHERE id IN (1, 22);
SELECT * FROM vd ORDER BY id;
BEGIN;
INSERT INTO vd (id) VALUES (30);
ALTER TABLE vd ADD COLUMN undone int;
INSERT INTO vd (id, undone) VALUES (31, 1);
ROLLBACK;
SELECT count(*) FROM vd WHERE id >= 30;
CALL ducklake.flush_volatile_buffer('vd');
SELECT * FROM vd ORDER BY id;

-- The buffer can be dropped, which flushes it, and added again
INSERT INTO vd (id) VALUES (40);
ALTER TABLE vd SET (ducklake.volatile_buffer = false);
SELECT count(*) FROM ducklake.volatile_buffer WHERE relid = 'vd'::regclass;
SELECT count(*) FROM pg_class WHERE relname LIKE 'volatile\_%\_' || 'vd'::regclass::oid || '%';
SELECT ducklake.rowid() IS NULL AS buffered, id FROM vd WHERE id = 40;
UPDATE vd SET note = 'plain' WHERE id = 40;
ALTER TABLE vd SET (ducklake.volatile_buffer = true);
ALTER TABLE vd SET (ducklake.volatile_buffer = true);
INSERT INTO vd (id) VALUES (41);
UPDATE vd SET note = 'buffered' WHERE id IN (40, 41);
SELECT ducklake.rowid() IS NULL AS buffered, id, note FROM vd WHERE id >= 40 ORDER BY id;
ALTER TABLE vd RESET (ducklake.volatile_buffer);
SELECT ducklake.rowid() IS NULL AS buffered, id, note FROM vd WHERE id >= 40 ORDER BY id;
ALTER TABLE vd SET (ducklake.volatile_buffer = true, fillfactor = 50);
ALTER TABLE vd SET (ducklake.unknown = 1);
CREATE TABLE vd_heap (id int);
ALTER TABLE vd_heap SET (ducklake.volatile_buffer = true);

DROP TABLE vd_heap;
DROP TABLE vd;
DROP TABLE vd_src;
