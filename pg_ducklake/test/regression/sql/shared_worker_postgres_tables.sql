-- A backend without a DuckDB instance: the shared worker runs its queries and
-- asks it for the rows of the PostgreSQL tables they read, so those rows are
-- the ones the backend's user, snapshot and transaction see.
SET ducklake.use_shared_worker = on;
SET ducklake.backend_duckdb = off;

CREATE TABLE swp_lake (id int, v text) USING ducklake;
INSERT INTO swp_lake VALUES (1, 'one'), (2, 'two'), (3, 'three');

CREATE TABLE swp_heap (id int PRIMARY KEY, n numeric(10, 2), t text, ts timestamptz, arr int[], gone int,
                       "Odd ""Name" int);
ALTER TABLE swp_heap DROP COLUMN gone;
INSERT INTO swp_heap
SELECT g, g * 1.5, 'h' || g, '2024-01-01 00:00:00+00'::timestamptz + g * interval '1 hour', ARRAY[g, g + 1], g * 10
FROM generate_series(1, 20) g;
INSERT INTO swp_heap VALUES (21, NULL, NULL, NULL, NULL, NULL);

SELECT h.*, l.v FROM swp_heap h JOIN swp_lake l USING (id) ORDER BY id;
SELECT count(*) FROM swp_heap, swp_lake;
SELECT h.id FROM swp_heap h, swp_lake l WHERE l.id = 1 AND h.n IS NULL;
SELECT h.id, h.t FROM swp_heap h, swp_lake l
WHERE l.id = 1 AND h."Odd ""Name" IN (20, 190) AND h.t LIKE 'h%' ORDER BY 1;

-- Projection, filters and an index-ordered Top-N run in PostgreSQL.
EXPLAIN (COSTS OFF) SELECT h.t FROM swp_heap h JOIN swp_lake l USING (id) WHERE h.t <> 'h2' AND h.n > 2;
SELECT h.t FROM swp_heap h JOIN swp_lake l USING (id) WHERE h.t <> 'h2' AND h.n > 2;
EXPLAIN (COSTS OFF) SELECT h.id, l.v
FROM (SELECT id FROM swp_heap ORDER BY id DESC LIMIT 3) h JOIN swp_lake l ON l.id = h.id - 18;
SELECT h.id, l.v
FROM (SELECT id FROM swp_heap ORDER BY id DESC LIMIT 3) h JOIN swp_lake l ON l.id = h.id - 18 ORDER BY 1;

-- Views, temp tables and partitioned tables.
CREATE VIEW swp_view AS SELECT id, t FROM swp_heap WHERE id <= 2;
CREATE TEMP TABLE swp_temp (id int);
INSERT INTO swp_temp VALUES (2), (3);
CREATE TABLE swp_part (id int, p text) PARTITION BY RANGE (id);
CREATE TABLE swp_part_1 PARTITION OF swp_part FOR VALUES FROM (0) TO (2);
CREATE TABLE swp_part_2 PARTITION OF swp_part FOR VALUES FROM (2) TO (10);
INSERT INTO swp_part VALUES (1, 'p1'), (2, 'p2'), (3, 'p3');
SELECT l.v, w.t FROM swp_lake l JOIN swp_view w USING (id) ORDER BY 1;
SELECT l.v, p.p FROM swp_lake l JOIN swp_temp USING (id) JOIN swp_part p USING (id) ORDER BY 1;

-- Writes fed by PostgreSQL tables, including this transaction's own changes.
BEGIN;
INSERT INTO swp_temp VALUES (1);
DELETE FROM swp_temp WHERE id = 3;
INSERT INTO swp_lake SELECT h.id + 100, h.t FROM swp_heap h JOIN swp_temp USING (id);
UPDATE swp_lake l SET v = h.t FROM swp_heap h WHERE h.id = l.id AND l.id = 3;
SELECT * FROM swp_lake ORDER BY id;
ROLLBACK;
MERGE INTO swp_lake l USING swp_temp s ON l.id = s.id
WHEN MATCHED THEN UPDATE SET v = 'merged'
WHEN NOT MATCHED THEN INSERT VALUES (s.id, 'new');
SELECT * FROM swp_lake ORDER BY id;

-- A PostgreSQL table as the target.
CREATE TABLE swp_sink (id int, v text);
INSERT INTO swp_sink SELECT l.id, l.v FROM swp_lake l JOIN swp_temp USING (id);
INSERT INTO swp_sink SELECT l.id, s.v || '!' FROM swp_lake l JOIN swp_sink s USING (id);
SELECT * FROM swp_sink ORDER BY 1, 2;

-- The rows are read as the current user: privileges and row security apply.
CREATE TABLE swp_secret (id int, owner text);
INSERT INTO swp_secret VALUES (1, 'swp_user'), (2, 'somebody');
CREATE USER swp_user IN ROLE ducklake_reader;
GRANT ALL ON ALL TABLES IN SCHEMA ducklake TO swp_user;
GRANT ALL ON ALL SEQUENCES IN SCHEMA ducklake TO swp_user;
GRANT SELECT ON swp_lake TO swp_user;
SET ROLE swp_user;
SELECT s.id FROM swp_secret s JOIN swp_lake USING (id);
RESET ROLE;
GRANT SELECT ON swp_secret TO swp_user;
ALTER TABLE swp_secret ENABLE ROW LEVEL SECURITY;
CREATE POLICY swp_policy ON swp_secret USING (owner = current_user);
SET ROLE swp_user;
SELECT s.id, s.owner FROM swp_secret s JOIN swp_lake USING (id);
RESET ROLE;
SELECT s.id, s.owner FROM swp_secret s JOIN swp_lake USING (id) ORDER BY 1;

-- A type DuckDB cannot read fails only when the query reads it.
ALTER TABLE swp_secret ADD COLUMN o oid;
SELECT s.id FROM swp_secret s JOIN swp_lake USING (id) ORDER BY 1;
SELECT s.o FROM swp_secret s JOIN swp_lake USING (id);

-- Volatile buffers flush through the worker.
CREATE TABLE swp_buffered (id int, v text) USING ducklake WITH (ducklake.volatile_buffer = true);
INSERT INTO swp_buffered VALUES (1, 'a'), (2, 'b'), (3, 'c');
UPDATE swp_buffered SET v = 'B' WHERE id = 2;
CALL ducklake.flush_volatile_buffer('swp_buffered');
DELETE FROM swp_buffered WHERE id = 1;
INSERT INTO swp_buffered VALUES (4, 'd');
SELECT ducklake.rowid() IS NULL AS buffered, * FROM swp_buffered ORDER BY id;
ALTER TABLE swp_buffered ADD COLUMN extra int;
SELECT ducklake.rowid() IS NULL AS buffered, * FROM swp_buffered ORDER BY id;

SELECT backend_has_engine FROM ducklake.worker_stats();

DROP TABLE swp_buffered, swp_sink, swp_secret, swp_part, swp_lake;
DROP VIEW swp_view;
DROP TABLE swp_heap;
DROP OWNED BY swp_user;
DROP USER swp_user;
RESET ducklake.backend_duckdb;
RESET ducklake.use_shared_worker;
