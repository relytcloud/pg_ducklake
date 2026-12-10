-- Upstream: test/sql/stats/alter_type_stats_reseed.test
-- Skip: PostgreSQL has no HUGEINT type, so the hugeint widening case is omitted.
-- Min/max invalidated by a type change must not be reseeded from a single later file.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE FUNCTION upstream_alter_reseed_bounds(tbl text) RETURNS TABLE (column_name text, min_value text, max_value text)
LANGUAGE sql AS $$
  SELECT c.column_name::text, s.min_value::text, s.max_value::text
  FROM ducklake.ducklake_table_column_stats s
  JOIN ducklake.ducklake_table t USING (table_id)
  JOIN ducklake.ducklake_column c USING (table_id, column_id)
  WHERE t.table_name = tbl AND t.end_snapshot IS NULL AND c.end_snapshot IS NULL
  ORDER BY c.column_id
$$;
-- Integral widening keeps bounds through the transaction.
CREATE TABLE upstream_alter_reseed (c integer) USING ducklake;
INSERT INTO upstream_alter_reseed SELECT i + 1000 FROM generate_series(0, 999) AS g(i);
SELECT min_value, max_value FROM upstream_alter_reseed_bounds('upstream_alter_reseed');
BEGIN;
ALTER TABLE upstream_alter_reseed ALTER COLUMN c TYPE bigint;
INSERT INTO upstream_alter_reseed SELECT i + 4000 FROM generate_series(0, 99) AS g(i);
COMMIT;
SELECT min_value, max_value FROM upstream_alter_reseed_bounds('upstream_alter_reseed');
INSERT INTO upstream_alter_reseed SELECT i + 6000 FROM generate_series(0, 99) AS g(i);
SELECT min_value, max_value FROM upstream_alter_reseed_bounds('upstream_alter_reseed');
SELECT count(*) FROM upstream_alter_reseed;
SELECT count(*) FROM upstream_alter_reseed WHERE c < 1500;
SELECT count(*) FROM upstream_alter_reseed WHERE c >= 6000;
SELECT min(c), max(c) FROM upstream_alter_reseed;
-- Float widening keeps the widened bounds.
CREATE TABLE upstream_alter_reseed_float (c real) USING ducklake;
INSERT INTO upstream_alter_reseed_float SELECT i + 1000 FROM generate_series(0, 999) AS g(i);
BEGIN;
ALTER TABLE upstream_alter_reseed_float ALTER COLUMN c TYPE double precision;
INSERT INTO upstream_alter_reseed_float SELECT i + 4000 FROM generate_series(0, 99) AS g(i);
COMMIT;
INSERT INTO upstream_alter_reseed_float SELECT i + 6000 FROM generate_series(0, 99) AS g(i);
SELECT min_value::float8, max_value::float8 FROM upstream_alter_reseed_bounds('upstream_alter_reseed_float');
SELECT count(*) FROM upstream_alter_reseed_float WHERE c < 1500;
SELECT min(c), max(c) FROM upstream_alter_reseed_float;
-- Integer to double widening drops the bounds and never reseeds them.
CREATE TABLE upstream_alter_reseed_int_double (c integer) USING ducklake;
INSERT INTO upstream_alter_reseed_int_double SELECT i + 1000 FROM generate_series(0, 999) AS g(i);
BEGIN;
ALTER TABLE upstream_alter_reseed_int_double ALTER COLUMN c TYPE double precision;
INSERT INTO upstream_alter_reseed_int_double SELECT i + 4000 FROM generate_series(0, 99) AS g(i);
COMMIT;
INSERT INTO upstream_alter_reseed_int_double SELECT i + 6000 FROM generate_series(0, 99) AS g(i);
SELECT min_value IS NULL AS no_min, max_value IS NULL AS no_max
FROM upstream_alter_reseed_bounds('upstream_alter_reseed_int_double');
SELECT count(*) FROM upstream_alter_reseed_int_double WHERE c < 1500;
SELECT min(c), max(c) FROM upstream_alter_reseed_int_double;
-- Separate transactions keep the bounds.
CREATE TABLE upstream_alter_reseed_ctrl (c integer) USING ducklake;
INSERT INTO upstream_alter_reseed_ctrl SELECT i + 1000 FROM generate_series(0, 999) AS g(i);
ALTER TABLE upstream_alter_reseed_ctrl ALTER COLUMN c TYPE bigint;
INSERT INTO upstream_alter_reseed_ctrl SELECT i + 4000 FROM generate_series(0, 99) AS g(i);
INSERT INTO upstream_alter_reseed_ctrl SELECT i + 6000 FROM generate_series(0, 99) AS g(i);
SELECT min_value, max_value FROM upstream_alter_reseed_bounds('upstream_alter_reseed_ctrl');
SELECT count(*) FROM upstream_alter_reseed_ctrl WHERE c < 1500;
-- Decimal widening keeps the bounds.
CREATE TABLE upstream_alter_reseed_dec (c numeric(9,2)) USING ducklake;
INSERT INTO upstream_alter_reseed_dec SELECT i + 1000 FROM generate_series(0, 999) AS g(i);
BEGIN;
ALTER TABLE upstream_alter_reseed_dec ALTER COLUMN c TYPE numeric(18,2);
INSERT INTO upstream_alter_reseed_dec SELECT i + 4000 FROM generate_series(0, 99) AS g(i);
COMMIT;
INSERT INTO upstream_alter_reseed_dec SELECT i + 6000 FROM generate_series(0, 99) AS g(i);
SELECT min_value, max_value FROM upstream_alter_reseed_bounds('upstream_alter_reseed_dec');
SELECT count(*) FROM upstream_alter_reseed_dec WHERE c < 1500;
DROP FUNCTION upstream_alter_reseed_bounds;
DROP TABLE upstream_alter_reseed;
DROP TABLE upstream_alter_reseed_float;
DROP TABLE upstream_alter_reseed_int_double;
DROP TABLE upstream_alter_reseed_ctrl;
DROP TABLE upstream_alter_reseed_dec;
