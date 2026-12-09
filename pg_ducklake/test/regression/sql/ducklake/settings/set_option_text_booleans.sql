-- Upstream: test/sql/settings/set_option_text_booleans.test
-- set_option accepts the text values 'true' and 'false' for every boolean option.
CALL ducklake.set_option('require_commit_message', 'false');
CALL ducklake.set_option('hive_file_pattern', 'true');
CALL ducklake.set_option('auto_compact', 'true');
CALL ducklake.set_option('per_thread_output', 'true');
CALL ducklake.set_option('write_deletion_vectors', 'true');
CALL ducklake.set_option('sort_on_insert', 'true');
SELECT option_name, value FROM ducklake.options()
WHERE option_name IN ('require_commit_message', 'hive_file_pattern', 'auto_compact', 'per_thread_output', 'write_deletion_vectors', 'sort_on_insert')
  AND scope = 'GLOBAL' ORDER BY option_name;
CALL ducklake.set_option('hive_file_pattern', 'false');
CALL ducklake.set_option('auto_compact', 'false');
CALL ducklake.set_option('per_thread_output', 'false');
CALL ducklake.set_option('write_deletion_vectors', 'false');
CALL ducklake.set_option('sort_on_insert', 'false');
SELECT option_name, value FROM ducklake.options()
WHERE option_name IN ('require_commit_message', 'hive_file_pattern', 'auto_compact', 'per_thread_output', 'write_deletion_vectors', 'sort_on_insert')
  AND scope = 'GLOBAL' ORDER BY option_name;
CALL ducklake.set_option('require_commit_message', 'maybe');
CALL ducklake.set_option('hive_file_pattern', 'maybe');
CALL ducklake.set_option('auto_compact', 'maybe');
CALL ducklake.set_option('per_thread_output', 'maybe');
CALL ducklake.set_option('write_deletion_vectors', 'maybe');
CALL ducklake.set_option('sort_on_insert', 'maybe');
CALL ducklake.set_option('require_commit_message', 'true');
SELECT value FROM ducklake.options() WHERE option_name = 'require_commit_message' AND scope = 'GLOBAL';
CREATE TABLE upstream_sotb_t (i integer) USING ducklake;
DELETE FROM ducklake.ducklake_metadata
WHERE key IN ('require_commit_message', 'hive_file_pattern', 'auto_compact', 'per_thread_output', 'write_deletion_vectors', 'sort_on_insert')
  AND scope IS NULL;
CALL ducklake.recycle_ddb();
SELECT count(*) FROM ducklake.options()
WHERE option_name IN ('require_commit_message', 'hive_file_pattern', 'auto_compact', 'per_thread_output', 'write_deletion_vectors', 'sort_on_insert')
  AND scope = 'GLOBAL';
SELECT count(*) FROM pg_class WHERE relname = 'upstream_sotb_t';
