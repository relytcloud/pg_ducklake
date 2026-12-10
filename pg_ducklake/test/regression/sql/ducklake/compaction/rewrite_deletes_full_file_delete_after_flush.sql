-- Upstream: test/sql/compaction/rewrite_deletes_full_file_delete_after_flush.test
-- Rewriting after flushing a full-file delete keeps current and historical visibility.
CALL ducklake.set_option('data_inlining_row_limit', 100);
CREATE TABLE upstream_rewrite_full_flush (id integer) USING ducklake;
CALL ducklake.set_option('per_thread_output', true, 'upstream_rewrite_full_flush'::regclass);
INSERT INTO upstream_rewrite_full_flush SELECT i FROM generate_series(0, 19) AS g(i);
SELECT max(snapshot_id) AS inserted_snapshot FROM ducklake.ducklake_snapshot \gset
DELETE FROM upstream_rewrite_full_flush WHERE id < 20;
SELECT max(snapshot_id) AS deleted_snapshot FROM ducklake.ducklake_snapshot \gset
SELECT * FROM ducklake.flush_inlined_data('upstream_rewrite_full_flush'::regclass);
CALL ducklake.set_option('rewrite_delete_threshold', 0);
SELECT * FROM ducklake.rewrite_data_files('upstream_rewrite_full_flush'::regclass);
SELECT count(*) AS file_versions,
       count(*) FILTER (WHERE f.record_count = 0) AS empty_files,
       count(*) FILTER (WHERE f.end_snapshot IS NULL) AS live_files
FROM ducklake.ducklake_data_file f
JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_rewrite_full_flush' AND t.end_snapshot IS NULL;
SELECT count(*) FROM upstream_rewrite_full_flush;
SELECT count(*) FROM ducklake.time_travel('upstream_rewrite_full_flush', :inserted_snapshot);
SELECT count(*) FROM ducklake.time_travel('upstream_rewrite_full_flush', :deleted_snapshot);
DROP TABLE upstream_rewrite_full_flush;
