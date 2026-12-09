-- Upstream: test/sql/delete/deletion_vector_inlined_flush.test
-- Flushing inlined file deletions writes puffin deletion vectors when write_deletion_vectors is enabled.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CALL ducklake.set_option('write_deletion_vectors', true);
-- 100 rows exceed the inline limit, so this materializes a real data file
CREATE TABLE upstream_dv_inl_flush USING ducklake AS SELECT i AS id FROM generate_series(0, 99) AS g(i);
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_dv_inl_flush' AND end_snapshot IS NULL \gset
SELECT count(*) AS data_files FROM ducklake.ducklake_data_file WHERE table_id = :tid;
SELECT max(snapshot_id) AS v_data FROM ducklake.ducklake_snapshot \gset
-- small deletes land as inlined file deletions (no delete file yet)
DELETE FROM upstream_dv_inl_flush WHERE id = 0;
DELETE FROM upstream_dv_inl_flush WHERE id = 1;
SELECT count(*) AS delete_files FROM ducklake.ducklake_delete_file WHERE table_id = :tid;
SELECT count(*) >= 0 AS flushed FROM ducklake.flush_inlined_data('upstream_dv_inl_flush'::regclass);
-- the flush produced a puffin deletion vector
SELECT DISTINCT format FROM ducklake.ducklake_delete_file WHERE table_id = :tid AND end_snapshot IS NULL;
SELECT count(*), count(*) FILTER (WHERE id IN (0, 1)) AS deleted_ids FROM upstream_dv_inl_flush;
SELECT count(*) FROM ducklake.time_travel('upstream_dv_inl_flush'::regclass, :v_data);
SELECT max(snapshot_id) AS v_flush1 FROM ducklake.ducklake_snapshot \gset
-- a further delete + flush merges into the existing puffin deletion vector
DELETE FROM upstream_dv_inl_flush WHERE id = 2;
SELECT count(*) >= 0 AS flushed FROM ducklake.flush_inlined_data('upstream_dv_inl_flush'::regclass);
SELECT count(*) AS active_delete_files, min(format) AS format, max(delete_count) AS delete_count
FROM ducklake.ducklake_delete_file WHERE table_id = :tid AND end_snapshot IS NULL;
SELECT count(*), count(*) FILTER (WHERE id IN (0, 1, 2)) AS deleted_ids FROM upstream_dv_inl_flush;
-- the state after the first flush still has id 2
SELECT count(*), count(*) FILTER (WHERE r['id']::integer = 2) AS id_2
FROM ducklake.time_travel('upstream_dv_inl_flush'::regclass, :v_flush1) r;
DROP TABLE upstream_dv_inl_flush;
CALL ducklake.set_option('write_deletion_vectors', false);
CALL ducklake.set_option('data_inlining_row_limit', 0);
