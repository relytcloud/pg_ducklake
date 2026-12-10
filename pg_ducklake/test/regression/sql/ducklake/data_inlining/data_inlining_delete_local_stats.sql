-- Upstream: test/sql/data_inlining/data_inlining_delete_local_stats.test
-- The STRUCT type-change cases are omitted: STRUCT columns have no PostgreSQL DDL spelling.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE FUNCTION upstream_dls_stats(tbl text)
RETURNS TABLE (column_name text, contains_null boolean, min_value text, max_value text)
LANGUAGE sql AS $$
  SELECT c.column_name::text, s.contains_null, s.min_value::text, s.max_value::text
  FROM ducklake.ducklake_table t
  JOIN ducklake.ducklake_column c ON c.table_id = t.table_id AND c.end_snapshot IS NULL
  JOIN ducklake.ducklake_table_column_stats s ON s.table_id = c.table_id AND s.column_id = c.column_id
  WHERE t.table_name = tbl AND t.end_snapshot IS NULL
  ORDER BY c.column_order
$$;

CREATE TABLE upstream_dls_t (id integer) USING ducklake;
BEGIN;
INSERT INTO upstream_dls_t VALUES (1), (6);
DELETE FROM upstream_dls_t WHERE id = 1;
COMMIT;
SELECT min(id), max(id), count(*) FROM upstream_dls_t;
SELECT * FROM upstream_dls_stats('upstream_dls_t');

-- an update deletes the old row
CREATE TABLE upstream_dls_u (id integer, s text) USING ducklake;
BEGIN;
INSERT INTO upstream_dls_u VALUES (1, 'a'), (6, 'b');
UPDATE upstream_dls_u SET id = 3, s = 'c' WHERE id = 1;
COMMIT;
SELECT min(id), max(id), min(s), max(s) FROM upstream_dls_u;
SELECT * FROM upstream_dls_stats('upstream_dls_u');

-- a deleted value leaves only NULLs
CREATE TABLE upstream_dls_n (id integer) USING ducklake;
BEGIN;
INSERT INTO upstream_dls_n VALUES (NULL), (5);
DELETE FROM upstream_dls_n WHERE id = 5;
COMMIT;
SELECT min(id), max(id) FROM upstream_dls_n;
SELECT * FROM upstream_dls_stats('upstream_dls_n');

-- every row deleted, then new rows inserted
CREATE TABLE upstream_dls_a (id integer) USING ducklake;
BEGIN;
INSERT INTO upstream_dls_a VALUES (1), (2);
DELETE FROM upstream_dls_a;
INSERT INTO upstream_dls_a VALUES (5), (7);
COMMIT;
SELECT min(id), max(id), count(*) FROM upstream_dls_a;
SELECT * FROM upstream_dls_stats('upstream_dls_a');

-- every local row deleted
CREATE TABLE upstream_dls_e (id integer) USING ducklake;
INSERT INTO upstream_dls_e VALUES (4);
BEGIN;
INSERT INTO upstream_dls_e VALUES (1), (9);
DELETE FROM upstream_dls_e WHERE id <> 4;
COMMIT;
SELECT min(id), max(id), count(*) FROM upstream_dls_e;
SELECT * FROM upstream_dls_stats('upstream_dls_e');

-- a column added in the same transaction
CREATE TABLE upstream_dls_c (id integer) USING ducklake;
BEGIN;
INSERT INTO upstream_dls_c VALUES (1), (6);
ALTER TABLE upstream_dls_c ADD COLUMN v integer DEFAULT 9;
DELETE FROM upstream_dls_c WHERE id = 1;
INSERT INTO upstream_dls_c VALUES (7, 3);
COMMIT;
SELECT min(id), max(id), min(v), max(v) FROM upstream_dls_c;
SELECT * FROM upstream_dls_stats('upstream_dls_c');

-- a column added after the delete
CREATE TABLE upstream_dls_d (id integer) USING ducklake;
BEGIN;
INSERT INTO upstream_dls_d VALUES (1), (6);
DELETE FROM upstream_dls_d WHERE id = 1;
ALTER TABLE upstream_dls_d ADD COLUMN v integer DEFAULT 9;
COMMIT;
SELECT min(id), max(id), min(v), max(v) FROM upstream_dls_d;
SELECT * FROM upstream_dls_stats('upstream_dls_d');

DROP TABLE upstream_dls_t, upstream_dls_u, upstream_dls_n, upstream_dls_a,
           upstream_dls_e, upstream_dls_c, upstream_dls_d;
DROP FUNCTION upstream_dls_stats(text);
CALL ducklake.set_option('data_inlining_row_limit', 0);
