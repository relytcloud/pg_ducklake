-- Upstream: test/sql/rewrite_data_files/test_rewrite_inlined_deletes_flush.test
-- Flushing inlined deletes of a rewritten data file keeps a single delete file per snapshot.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CALL ducklake.set_option('rewrite_delete_threshold', 0);
CREATE TABLE upstream_rewrite_inlined_flush USING ducklake AS SELECT g AS id FROM generate_series(0, 49) AS g;
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_rewrite_inlined_flush' AND end_snapshot IS NULL \gset
-- A delete file for the data file.
DELETE FROM upstream_rewrite_inlined_flush WHERE id >= 40;
CALL ducklake.set_option('data_inlining_row_limit', 100);
-- Followed by inlined deletes against the same data file.
DELETE FROM upstream_rewrite_inlined_flush WHERE id < 15;
SELECT max(snapshot_id) AS middle FROM ducklake.ducklake_snapshot \gset
SELECT count(*) FROM ducklake.time_travel('upstream_rewrite_inlined_flush'::regclass, :middle);
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.rewrite_data_files('upstream_rewrite_inlined_flush'::regclass) AS r;
SELECT count(*) >= 0 AS flushed FROM ducklake.flush_inlined_data('upstream_rewrite_inlined_flush'::regclass);
SELECT count(*) FROM upstream_rewrite_inlined_flush;
SELECT count(*) FROM ducklake.time_travel('upstream_rewrite_inlined_flush'::regclass, :middle - 1);
SELECT count(*), min(r['id']::integer), max(r['id']::integer)
FROM ducklake.time_travel('upstream_rewrite_inlined_flush'::regclass, :middle) AS r;
-- The retired data file has one delete file at the middle snapshot.
SELECT count(*) FROM ducklake.ducklake_delete_file del
JOIN ducklake.ducklake_data_file data USING (data_file_id)
WHERE data.table_id = :tid AND data.end_snapshot IS NOT NULL
  AND del.begin_snapshot <= :middle
  AND (del.end_snapshot IS NULL OR del.end_snapshot > :middle);
SELECT format('SELECT count(*) AS inlined_deletes FROM ducklake.ducklake_inlined_delete_%s', :tid) AS q \gset
:q;
DROP TABLE upstream_rewrite_inlined_flush;
CALL ducklake.set_option('rewrite_delete_threshold', 0.95);
CALL ducklake.set_option('data_inlining_row_limit', 0);
