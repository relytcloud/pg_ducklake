-- Upstream: test/sql/settings/set_option_null.test
-- set_option with a NULL value raises a regular error.
CALL ducklake.set_option('parquet_compression', NULL);
CALL ducklake.set_option('parquet_version', NULL);
CALL ducklake.set_option('parquet_compression_level', NULL);
CALL ducklake.set_option('data_inlining_row_limit', NULL);
CALL ducklake.set_option('parquet_row_group_size', NULL);
CALL ducklake.set_option('parquet_row_group_size_bytes', NULL);
CALL ducklake.set_option('target_file_size', NULL);
CALL ducklake.set_option('require_commit_message', NULL);
CALL ducklake.set_option('hive_file_pattern', NULL);
CALL ducklake.set_option('rewrite_delete_threshold', NULL);
CALL ducklake.set_option('delete_older_than', NULL);
CALL ducklake.set_option('expire_older_than', NULL);
CALL ducklake.set_option('auto_compact', NULL);
CALL ducklake.set_option('per_thread_output', NULL);
CALL ducklake.set_option('write_deletion_vectors', NULL);
CALL ducklake.set_option('sort_on_insert', NULL);
CREATE TABLE upstream_son_t (i integer, j integer) USING ducklake;
CALL ducklake.set_option('parquet_compression', NULL, 'upstream_son_t'::regclass);
-- a NULL list of columns clears skip_stats_columns
CALL ducklake.set_option('skip_stats_columns', 'j', 'upstream_son_t'::regclass);
SELECT value FROM ducklake.options() WHERE option_name = 'skip_stats_columns' AND scope_entry = 'public.upstream_son_t';
CALL ducklake.set_option('skip_stats_columns', NULL, 'upstream_son_t'::regclass);
SELECT count(*) FROM ducklake.options() WHERE option_name = 'skip_stats_columns' AND scope_entry = 'public.upstream_son_t' AND value <> '';
DROP TABLE upstream_son_t;
