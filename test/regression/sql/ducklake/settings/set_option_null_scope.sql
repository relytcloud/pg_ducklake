-- Upstream: test/sql/settings/set_option_null_scope.test
-- set_option refuses a NULL schema or table scope instead of setting the option globally.
CREATE TABLE upstream_sons_t (i integer) USING ducklake;
SELECT count(*) AS global_options FROM ducklake.options()
WHERE option_name IN ('parquet_compression', 'target_file_size') AND scope = 'GLOBAL' \gset
CALL ducklake.set_option('parquet_compression', 'gzip', NULL::regclass);
CALL ducklake.set_option('target_file_size', '1MB', NULL::regnamespace);
SELECT count(*) = :global_options AS not_set_globally FROM ducklake.options()
WHERE option_name IN ('parquet_compression', 'target_file_size') AND scope = 'GLOBAL';
CALL ducklake.set_option('parquet_compression', 'zstd', 'upstream_sons_t'::regclass);
SELECT value, scope, scope_entry FROM ducklake.options()
WHERE option_name = 'parquet_compression' AND scope_entry = 'public.upstream_sons_t';
DROP TABLE upstream_sons_t;
