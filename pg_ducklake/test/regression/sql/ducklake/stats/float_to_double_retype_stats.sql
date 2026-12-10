-- Upstream: test/sql/stats/float_to_double_retype_stats.test
-- Skip: PostgreSQL has no anonymous STRUCT or MAP column types, so the struct-field and map-value cases are omitted.
-- Skip: the FileSystem log of the embedded DuckDB is not asserted; the renamed-table read keeps its result check.
-- Min/max stats written for a real column keep covering its values after a retype to double precision.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE FUNCTION upstream_f2d_bounds(tbl text) RETURNS TABLE (column_name text, min_value text, max_value text)
LANGUAGE sql AS $$
  SELECT c.column_name::text, s.min_value::text, s.max_value::text
  FROM ducklake.ducklake_table_column_stats s
  JOIN ducklake.ducklake_table t USING (table_id)
  JOIN ducklake.ducklake_column c USING (table_id, column_id)
  WHERE t.table_name = tbl AND t.end_snapshot IS NULL AND c.end_snapshot IS NULL
  ORDER BY c.column_id
$$;
CREATE TABLE upstream_f2d_t (v real) USING ducklake;
INSERT INTO upstream_f2d_t SELECT 0.1::real FROM generate_series(1, 2048);
ALTER TABLE upstream_f2d_t ALTER COLUMN v TYPE double precision;
SELECT count(*), max(v) FROM upstream_f2d_t WHERE v > 0.1;
SELECT max(v) FROM upstream_f2d_t;
INSERT INTO upstream_f2d_t VALUES (0.05), (0.3);
SELECT count(*) FROM upstream_f2d_t WHERE v > 0.1 AND v < 0.2;
SELECT min(v), max(v) FROM upstream_f2d_t;
-- Insert before and after the retype in one transaction.
CREATE TABLE upstream_f2d_u (v real) USING ducklake;
BEGIN;
INSERT INTO upstream_f2d_u SELECT 0.1::real FROM generate_series(1, 10);
ALTER TABLE upstream_f2d_u ALTER COLUMN v TYPE double precision;
INSERT INTO upstream_f2d_u VALUES (0.05);
COMMIT;
SELECT count(*) FROM upstream_f2d_u WHERE v > 0.1 AND v < 0.2;
SELECT max(v) FROM upstream_f2d_u;
CREATE TABLE upstream_f2d_w (v real) USING ducklake;
BEGIN;
INSERT INTO upstream_f2d_w SELECT 0.1::real FROM generate_series(1, 10);
ALTER TABLE upstream_f2d_w ALTER COLUMN v TYPE double precision;
COMMIT;
SELECT count(*), max(v) FROM upstream_f2d_w WHERE v > 0.1;
-- Inlined rows.
CREATE TABLE upstream_f2d_i (v real) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 100, 'upstream_f2d_i'::regclass);
INSERT INTO upstream_f2d_i SELECT 0.1::real FROM generate_series(1, 10);
ALTER TABLE upstream_f2d_i ALTER COLUMN v TYPE double precision;
SELECT count(*), max(v) FROM upstream_f2d_i WHERE v > 0.1;
-- Inlined rows inserted before and after the retype in one transaction.
CREATE TABLE upstream_f2d_j (v real) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 100, 'upstream_f2d_j'::regclass);
BEGIN;
INSERT INTO upstream_f2d_j VALUES (0.1), (-0.1);
ALTER TABLE upstream_f2d_j ALTER COLUMN v TYPE double precision;
INSERT INTO upstream_f2d_j VALUES (0.05);
COMMIT;
SELECT min_value::float8, max_value::float8 FROM upstream_f2d_bounds('upstream_f2d_j');
SELECT count(*) FROM upstream_f2d_j WHERE v > 0.1;
-- Inlined rows written before the retype keep matching their own value.
CREATE TABLE upstream_f2d_k (v real) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 100, 'upstream_f2d_k'::regclass);
BEGIN;
INSERT INTO upstream_f2d_k VALUES (0.1);
ALTER TABLE upstream_f2d_k ALTER COLUMN v TYPE double precision;
COMMIT;
SELECT count(*) FROM upstream_f2d_k WHERE v = (SELECT max(v) FROM upstream_f2d_k);
SELECT count(*) FROM upstream_f2d_k WHERE v > (SELECT max(v) FROM upstream_f2d_k);
SELECT min_value IS NULL AS no_min, max_value IS NULL AS no_max FROM upstream_f2d_bounds('upstream_f2d_k');
-- Queries in the retyping transaction.
CREATE TABLE upstream_f2d_x (v real) USING ducklake;
INSERT INTO upstream_f2d_x SELECT 0.1::real FROM generate_series(1, 10);
INSERT INTO upstream_f2d_x VALUES (0.05), (0.3);
BEGIN;
ALTER TABLE upstream_f2d_x ALTER COLUMN v TYPE double precision;
SELECT count(*) FROM upstream_f2d_x WHERE v > 0.1 AND v < 0.2;
COMMIT;
BEGIN;
ALTER TABLE upstream_f2d_x RENAME TO upstream_f2d_x2;
SELECT count(*) FROM upstream_f2d_x2 WHERE v > 0.2;
ROLLBACK;
-- Files written before the column was real read as double precision without real rounding.
CREATE TABLE upstream_f2d_n (v integer) USING ducklake;
INSERT INTO upstream_f2d_n VALUES (16777219);
ALTER TABLE upstream_f2d_n ALTER COLUMN v TYPE real;
INSERT INTO upstream_f2d_n VALUES (0.5);
ALTER TABLE upstream_f2d_n ALTER COLUMN v TYPE double precision;
SELECT count(*) FROM upstream_f2d_n WHERE v < 16777219.5;
SELECT min(v), max(v) FROM upstream_f2d_n;
-- Rows that read the default of an added column read it as double precision without real rounding.
CREATE TABLE upstream_f2d_d (a integer) USING ducklake;
INSERT INTO upstream_f2d_d VALUES (0);
BEGIN;
INSERT INTO upstream_f2d_d VALUES (1);
ALTER TABLE upstream_f2d_d ADD COLUMN b real DEFAULT 3.14;
ALTER TABLE upstream_f2d_d ADD COLUMN c real DEFAULT 0.5;
COMMIT;
ALTER TABLE upstream_f2d_d ALTER COLUMN b TYPE double precision;
ALTER TABLE upstream_f2d_d ALTER COLUMN c TYPE double precision;
SELECT count(*) FROM upstream_f2d_d WHERE b = 3.14;
SELECT column_name, min_value::float8, max_value::float8
FROM upstream_f2d_bounds('upstream_f2d_d') WHERE column_name <> 'a';
CREATE TABLE upstream_f2d_e (a integer) USING ducklake;
INSERT INTO upstream_f2d_e VALUES (0);
BEGIN;
INSERT INTO upstream_f2d_e VALUES (1);
ALTER TABLE upstream_f2d_e ADD COLUMN b real DEFAULT 3.14;
ALTER TABLE upstream_f2d_e ALTER COLUMN b TYPE double precision;
COMMIT;
SELECT count(*) FROM upstream_f2d_e WHERE b = 3.14;
DROP FUNCTION upstream_f2d_bounds;
DROP TABLE upstream_f2d_t;
DROP TABLE upstream_f2d_u;
DROP TABLE upstream_f2d_w;
DROP TABLE upstream_f2d_i;
DROP TABLE upstream_f2d_j;
DROP TABLE upstream_f2d_k;
DROP TABLE upstream_f2d_x;
DROP TABLE upstream_f2d_n;
DROP TABLE upstream_f2d_d;
DROP TABLE upstream_f2d_e;
