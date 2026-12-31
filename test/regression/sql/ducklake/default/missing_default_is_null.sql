-- Upstream: test/sql/default/missing_default_is_null.test
CREATE TABLE upstream_missing_default (id integer, name text NOT NULL, l integer[]) USING ducklake;
ALTER TABLE upstream_missing_default ADD COLUMN added integer;
SELECT * FROM ducklake.query($$
  SELECT column_name, column_default IS NULL AS default_is_null FROM information_schema.columns
  WHERE table_catalog = 'pgducklake' AND table_name = 'upstream_missing_default' ORDER BY ordinal_position $$);
SELECT * FROM ducklake.query($$
  SELECT contains(sql, 'DEFAULT') AS has_default FROM duckdb_tables()
  WHERE database_name = 'pgducklake' AND table_name = 'upstream_missing_default' $$);
CALL ducklake.recycle_ddb();
SELECT * FROM ducklake.query($$
  SELECT column_name, column_default IS NULL AS default_is_null FROM information_schema.columns
  WHERE table_catalog = 'pgducklake' AND table_name = 'upstream_missing_default' ORDER BY ordinal_position $$);
SELECT * FROM ducklake.query($$
  SELECT contains(sql, 'DEFAULT') AS has_default FROM duckdb_tables()
  WHERE database_name = 'pgducklake' AND table_name = 'upstream_missing_default' $$);
SELECT column_name, column_default IS NULL AS pg_default_is_null FROM information_schema.columns
WHERE table_name = 'upstream_missing_default' ORDER BY ordinal_position;
INSERT INTO upstream_missing_default (name) VALUES ('x');
SELECT id, name, l, added FROM upstream_missing_default;
DROP TABLE upstream_missing_default;
