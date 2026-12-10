-- Upstream: test/sql/compaction/merge_adjacent_target_size_heuristics.test
-- merge_adjacent_files skips files at the target size and files that only move away from it when merged.
CALL ducklake.set_option('data_inlining_row_limit', 0);
-- two files of about 4KB each, which barely compress
CREATE TABLE upstream_matsh_t (i bigint) USING ducklake;
SELECT ducklake.raw_query($$ INSERT INTO pgducklake.public.upstream_matsh_t SELECT (hash(i) >> 1)::BIGINT FROM range(500) t(i) $$);
SELECT ducklake.raw_query($$ INSERT INTO pgducklake.public.upstream_matsh_t SELECT (hash(i + 1000) >> 1)::BIGINT FROM range(500) t(i) $$);
SELECT count(*) FROM ducklake.list_files('upstream_matsh_t'::regclass) AS r WHERE r['data_file_size_bytes']::bigint BETWEEN 3500 AND 4900;
-- with a 5KB target, merging both files ends up further from the target than either file on its own
CALL ducklake.set_option('target_file_size', '5KB');
SELECT * FROM ducklake.query($$
    SELECT table_name, files_processed, files_created
    FROM ducklake_merge_adjacent_files('pgducklake', 'upstream_matsh_t', schema => 'public', max_compacted_files => 1)
$$);
-- files at or above the target are skipped, also when max_file_size admits them
CALL ducklake.set_option('target_file_size', '1B');
SELECT * FROM ducklake.query($$
    SELECT table_name, files_processed, files_created
    FROM ducklake_merge_adjacent_files('pgducklake', 'upstream_matsh_t', schema => 'public', max_file_size => 1000000)
$$);
SELECT count(*) FROM ducklake.list_files('upstream_matsh_t'::regclass);
-- a target that fits both files merges them
CALL ducklake.set_option('target_file_size', '1MB');
SELECT * FROM ducklake.merge_adjacent_files('upstream_matsh_t'::regclass);
SELECT count(*), count(DISTINCT i) FROM upstream_matsh_t;
DELETE FROM ducklake.ducklake_metadata WHERE key = 'target_file_size' AND scope IS NULL;
SELECT count(*) FROM ducklake.options() WHERE option_name = 'target_file_size';
DROP TABLE upstream_matsh_t;
