-- Upstream: test/sql/catalog/schema_parent_column.test
-- A 1.1 catalog stores a NULL schema parent for flat schemas.
SELECT value FROM ducklake.ducklake_metadata WHERE key = 'version';
CREATE SCHEMA upstream_spc_s;
CREATE TABLE upstream_spc_s.t (i integer) USING ducklake;
CALL ducklake.recycle_ddb();
SELECT count(*) FROM upstream_spc_s.t;
SELECT schema_name, parent_schema_id FROM ducklake.ducklake_schema
WHERE schema_name IN ('main', 'upstream_spc_s') AND end_snapshot IS NULL ORDER BY schema_name;
DROP SCHEMA upstream_spc_s CASCADE;
