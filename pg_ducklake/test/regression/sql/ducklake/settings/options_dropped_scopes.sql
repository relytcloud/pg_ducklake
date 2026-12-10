-- Upstream: test/sql/settings/options_dropped_scopes.test
-- Expiring the snapshots of dropped tables removes their options.
-- Skip: the dropped-schema cases; PostgreSQL's DROP SCHEMA does not end the schema entry in the DuckLake catalog.
CREATE SCHEMA upstream_ods;
CREATE TABLE upstream_ods.t (i integer) USING ducklake;
CREATE TABLE upstream_ods.kept (i integer) USING ducklake;
CALL ducklake.set_option('parquet_compression', 'zstd', 'upstream_ods.t'::regclass);
CALL ducklake.set_option('parquet_compression', 'snappy', 'upstream_ods.kept'::regclass);
CALL ducklake.set_option('parquet_compression', 'gzip', 'upstream_ods'::regnamespace);
CREATE TEMP TABLE upstream_ods_scopes AS
SELECT 'schema' AS scope, schema_id AS scope_id FROM ducklake.ducklake_schema WHERE schema_name = 'upstream_ods' AND end_snapshot IS NULL
UNION ALL
SELECT 'table', table_id FROM ducklake.ducklake_table WHERE table_name IN ('t', 'kept') AND end_snapshot IS NULL
  AND schema_id = (SELECT schema_id FROM ducklake.ducklake_schema WHERE schema_name = 'upstream_ods' AND end_snapshot IS NULL);
CREATE TEMP VIEW upstream_ods_options AS
SELECT m.value, m.scope, o.scope_entry
FROM ducklake.ducklake_metadata m
JOIN upstream_ods_scopes s USING (scope, scope_id)
LEFT JOIN ducklake.options() o ON o.option_name = m.key AND o.value = m.value AND lower(o.scope) = m.scope AND o.scope_entry LIKE 'upstream_ods%'
WHERE m.key = 'parquet_compression';
DROP TABLE upstream_ods.t;
-- a dropped table keeps its options while a snapshot still sees it
SELECT * FROM upstream_ods_options ORDER BY value;
SELECT * FROM ducklake.query($$ SELECT count(*) > 0 AS expired FROM ducklake_expire_snapshots('pgducklake', older_than => now()) $$);
SELECT * FROM upstream_ods_options ORDER BY value;
DROP TABLE upstream_ods.kept;
SELECT * FROM ducklake.query($$ SELECT count(*) > 0 AS expired FROM ducklake_expire_snapshots('pgducklake', older_than => now()) $$);
SELECT * FROM upstream_ods_options ORDER BY value;
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_ods_options ORDER BY value;
DROP SCHEMA upstream_ods;
DELETE FROM ducklake.ducklake_metadata m USING upstream_ods_scopes s
WHERE m.key = 'parquet_compression' AND m.scope = s.scope AND m.scope_id = s.scope_id;
DROP VIEW upstream_ods_options;
DROP TABLE upstream_ods_scopes;
