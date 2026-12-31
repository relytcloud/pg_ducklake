-- Upstream: test/sql/rewrite_data_files/rewrite_deletion_vectors.test
-- Rewriting a data file with a multi-snapshot puffin deletion vector preserves data and time travel.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CALL ducklake.set_option('write_deletion_vectors', true);
CREATE TABLE upstream_rewrite_dv USING ducklake AS SELECT i AS id FROM generate_series(0, 999) AS g(i);
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_rewrite_dv' AND end_snapshot IS NULL \gset
SELECT max(snapshot_id) AS v_create FROM ducklake.ducklake_snapshot \gset
-- two deletes accumulate into one multi-snapshot puffin deletion vector
DELETE FROM upstream_rewrite_dv WHERE id < 100;
SELECT max(snapshot_id) AS v_d1 FROM ducklake.ducklake_snapshot \gset
DELETE FROM upstream_rewrite_dv WHERE id >= 100 AND id < 200;
SELECT max(snapshot_id) AS v_d2 FROM ducklake.ducklake_snapshot \gset
SELECT format, begin_snapshot = :v_d1 AS begins_at_d1, partial_max = :v_d2 AS partial_max_is_d2
FROM ducklake.ducklake_delete_file WHERE table_id = :tid AND end_snapshot IS NULL;
SELECT count(*) FROM upstream_rewrite_dv;
-- 20% deleted exceeds the threshold, so the file is rewritten
SELECT * FROM ducklake.query($$
  SELECT table_name, files_processed, files_created
  FROM ducklake_rewrite_data_files('pgducklake', 'upstream_rewrite_dv', schema => 'public', delete_threshold => 0.1) $$);
-- the live data is unchanged and carries no active delete file
SELECT count(*), min(id) FROM upstream_rewrite_dv;
SELECT count(*) FROM ducklake.ducklake_delete_file WHERE table_id = :tid AND end_snapshot IS NULL;
-- time travel through the pre-rewrite deletion vector still works
SELECT count(*), min(r['id']::integer) FROM ducklake.time_travel('upstream_rewrite_dv'::regclass, :v_create) r;
SELECT count(*), min(r['id']::integer) FROM ducklake.time_travel('upstream_rewrite_dv'::regclass, :v_d1) r;
SELECT count(*), min(r['id']::integer) FROM ducklake.time_travel('upstream_rewrite_dv'::regclass, :v_d2) r;
DROP TABLE upstream_rewrite_dv;
CALL ducklake.set_option('write_deletion_vectors', false);
