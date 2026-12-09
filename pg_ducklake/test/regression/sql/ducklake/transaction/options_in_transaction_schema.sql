-- Upstream: test/sql/transaction/options_in_transaction_schema.test
-- ducklake.options() resolves the scope of options inside a transaction with catalog changes.
CREATE SCHEMA upstream_options_schema;
CREATE TABLE upstream_options_schema.t (i integer) USING ducklake;
CALL ducklake.set_option('parquet_compression', 'zstd', 'upstream_options_schema'::regnamespace);
CALL ducklake.set_option('parquet_row_group_size', '3333', 'upstream_options_schema.t'::regclass);

-- a schema created in the transaction does not hide the committed schemas
BEGIN;
CREATE SCHEMA upstream_options_schema2;
CREATE TABLE upstream_options_schema2.t (i integer) USING ducklake;
SELECT option_name, scope, scope_entry FROM ducklake.options()
WHERE scope_entry LIKE 'upstream_options_schema%' ORDER BY 1, 2, 3;
COMMIT;

BEGIN;
ALTER TABLE upstream_options_schema.t RENAME TO t2;
SELECT option_name, scope_entry FROM ducklake.options() WHERE value = '3333';
COMMIT;
SELECT option_name, scope_entry FROM ducklake.options() WHERE value = '3333';

DROP TABLE upstream_options_schema2.t;
DROP SCHEMA upstream_options_schema2;
DROP TABLE upstream_options_schema.t2;
DELETE FROM ducklake.ducklake_metadata m USING ducklake.ducklake_schema s
WHERE m.scope = 'schema' AND m.scope_id = s.schema_id AND s.schema_name = 'upstream_options_schema';
DELETE FROM ducklake.ducklake_metadata WHERE key = 'parquet_row_group_size' AND value = '3333';
DROP SCHEMA upstream_options_schema;
