-- Upstream: test/sql/compaction/compaction_table_size_stats.test
-- Compactions keep the stored table size equal to the size of the live data files.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE VIEW upstream_ctss_sizes AS
SELECT t.table_name, s.record_count,
       s.file_size_bytes = (SELECT sum(f.file_size_bytes) FROM ducklake.ducklake_data_file f
                            WHERE f.table_id = t.table_id AND f.end_snapshot IS NULL) AS size_matches_live_files
FROM ducklake.ducklake_table_stats s JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.end_snapshot IS NULL AND t.table_name LIKE 'upstream_ctss_%';
-- the merged file is larger than its two sources
CREATE TABLE upstream_ctss_merged (id bigint) USING ducklake;
INSERT INTO upstream_ctss_merged SELECT i FROM generate_series(1, 100) AS g(i);
INSERT INTO upstream_ctss_merged SELECT i FROM generate_series(101, 200) AS g(i);
SELECT * FROM ducklake.merge_adjacent_files('upstream_ctss_merged'::regclass);
INSERT INTO upstream_ctss_merged SELECT i FROM generate_series(201, 300) AS g(i);
SELECT record_count, size_matches_live_files FROM upstream_ctss_sizes WHERE table_name = 'upstream_ctss_merged';
-- drops the merged file and keeps the last insert
DELETE FROM upstream_ctss_merged WHERE id <= 200;
SELECT count(*), sum(id) FROM upstream_ctss_merged;
SELECT record_count, size_matches_live_files FROM upstream_ctss_sizes WHERE table_name = 'upstream_ctss_merged';
-- only the first file is rewritten, so the second keeps its delete
CREATE TABLE upstream_ctss_rewritten (id bigint) USING ducklake;
INSERT INTO upstream_ctss_rewritten SELECT i FROM generate_series(0, 99) AS g(i);
INSERT INTO upstream_ctss_rewritten SELECT i FROM generate_series(100, 199) AS g(i);
DELETE FROM upstream_ctss_rewritten WHERE id < 60 OR id = 150;
SELECT * FROM ducklake.query($$
    SELECT files_processed, files_created
    FROM ducklake_rewrite_data_files('pgducklake', 'upstream_ctss_rewritten', schema => 'public', delete_threshold => 0.5)
$$);
SELECT size_matches_live_files FROM upstream_ctss_sizes WHERE table_name = 'upstream_ctss_rewritten';
-- drops the rewritten file
DELETE FROM upstream_ctss_rewritten WHERE id < 100;
SELECT count(*), sum(id) FROM upstream_ctss_rewritten;
SELECT size_matches_live_files FROM upstream_ctss_sizes WHERE table_name = 'upstream_ctss_rewritten';
-- the rewrite removes a fully deleted file without writing a new one
CREATE TABLE upstream_ctss_emptied (id bigint) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 100, 'upstream_ctss_emptied'::regclass);
INSERT INTO upstream_ctss_emptied SELECT i FROM generate_series(0, 19) AS g(i);
DELETE FROM upstream_ctss_emptied;
SELECT * FROM ducklake.flush_inlined_data('upstream_ctss_emptied'::regclass);
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_ctss_emptied'::regclass);
INSERT INTO upstream_ctss_emptied SELECT i FROM generate_series(100, 199) AS g(i);
DELETE FROM upstream_ctss_emptied WHERE id = 150;
SELECT * FROM ducklake.query($$
    SELECT files_processed, files_created
    FROM ducklake_rewrite_data_files('pgducklake', 'upstream_ctss_emptied', schema => 'public', delete_threshold => 0.5)
$$);
SELECT size_matches_live_files FROM upstream_ctss_sizes WHERE table_name = 'upstream_ctss_emptied';
-- the insert starts from the stored size, not from the stats cached before the rewrite
INSERT INTO upstream_ctss_emptied VALUES (1000);
SELECT size_matches_live_files FROM upstream_ctss_sizes WHERE table_name = 'upstream_ctss_emptied';
DROP VIEW upstream_ctss_sizes;
DROP TABLE upstream_ctss_merged, upstream_ctss_rewritten, upstream_ctss_emptied;
