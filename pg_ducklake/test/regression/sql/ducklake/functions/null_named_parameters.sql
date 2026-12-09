-- Upstream: test/sql/functions/null_named_parameters.test
-- NULL arguments of DuckLake table functions raise a clean error.
-- Named options have no ducklake.* spelling, so those calls go through ducklake.query.
CREATE TABLE upstream_null_named_params (i integer) USING ducklake;

\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_merge_adjacent_files('pgducklake', 'upstream_null_named_params', schema => NULL)$$);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_merge_adjacent_files('pgducklake', NULL)$$);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_rewrite_data_files('pgducklake', 'upstream_null_named_params', schema => NULL)$$);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_rewrite_data_files('pgducklake', 'upstream_null_named_params', schema => 'public', delete_threshold => NULL)$$);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_list_files('pgducklake', 'upstream_null_named_params', schema => NULL)$$);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_list_files('pgducklake', 'upstream_null_named_params', schema => 'public', snapshot_version => NULL)$$);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_list_files('pgducklake', 'upstream_null_named_params', schema => 'public', snapshot_time => NULL)$$);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_list_files('pgducklake', NULL)$$);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_flush_inlined_data('pgducklake', schema_name => NULL)$$);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_flush_inlined_data('pgducklake', table_name => NULL)$$);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_add_data_files('pgducklake', 'upstream_null_named_params', 'upstream_missing.parquet', schema => NULL)$$);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_add_data_files('pgducklake', 'upstream_null_named_params', 'upstream_missing.parquet', schema => 'public', allow_missing => NULL)$$);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_add_data_files('pgducklake', 'upstream_null_named_params', 'upstream_missing.parquet', schema => 'public', ignore_extra_columns => NULL)$$);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_add_data_files('pgducklake', 'upstream_null_named_params', 'upstream_missing.parquet', schema => 'public', hive_partitioning => NULL)$$);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_cleanup_old_files('pgducklake', dry_run => NULL)$$);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_cleanup_old_files('pgducklake', cleanup_all => NULL)$$);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_cleanup_old_files('pgducklake', older_than => NULL)$$);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_delete_orphaned_files('pgducklake', dry_run => NULL)$$);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;

-- the ducklake.* wrappers reject the NULL arguments they forward
\set VERBOSITY sqlstate
SELECT * FROM ducklake.list_files('public', NULL);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.list_files(NULL, 'upstream_null_named_params');
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
CALL ducklake.set_option(NULL, 'zstd');
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;

-- the catalog is still usable
SELECT count(*) FROM ducklake.merge_adjacent_files('upstream_null_named_params'::regclass);
DROP TABLE upstream_null_named_params;
