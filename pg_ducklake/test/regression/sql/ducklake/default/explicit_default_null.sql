-- Upstream: test/sql/default/explicit_default_null.test
CREATE TABLE upstream_explicit_default_null (a integer, b integer DEFAULT NULL, c integer DEFAULT 7, d text DEFAULT 'NULL') USING ducklake;
CALL ducklake.recycle_ddb();
SELECT * FROM ducklake.query($$
  SELECT column_name, column_default, column_default IS NULL AS is_null FROM duckdb_columns()
  WHERE database_name = 'pgducklake' AND table_name = 'upstream_explicit_default_null' ORDER BY column_index $$);
INSERT INTO upstream_explicit_default_null (a) VALUES (1);
INSERT INTO upstream_explicit_default_null VALUES (2, DEFAULT, DEFAULT, DEFAULT);
UPDATE upstream_explicit_default_null SET b = DEFAULT WHERE a = 1;
SELECT a, b, c, d FROM upstream_explicit_default_null ORDER BY a;
ALTER TABLE upstream_explicit_default_null ADD COLUMN e integer DEFAULT NULL;
ALTER TABLE upstream_explicit_default_null ALTER COLUMN c DROP DEFAULT;
CALL ducklake.recycle_ddb();
SELECT * FROM ducklake.query($$
  SELECT column_name, column_default, column_default IS NULL AS is_null FROM duckdb_columns()
  WHERE database_name = 'pgducklake' AND table_name = 'upstream_explicit_default_null' ORDER BY column_index $$);
INSERT INTO upstream_explicit_default_null (a) VALUES (3);
SELECT a, b, c, d, e FROM upstream_explicit_default_null ORDER BY a;
DROP TABLE upstream_explicit_default_null;
