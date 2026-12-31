-- Upstream: test/sql/delete/deletion_vector_multi_snapshot.test
-- Deletes on one file across snapshots produce one multi-blob puffin file with per-snapshot time travel.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CALL ducklake.set_option('write_deletion_vectors', true);
CREATE TABLE upstream_dv_multi_snap USING ducklake AS SELECT i AS id FROM generate_series(0, 9) AS g(i);
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_dv_multi_snap' AND end_snapshot IS NULL \gset
SELECT max(snapshot_id) AS v_create FROM ducklake.ducklake_snapshot \gset
-- three deletes against the same data file, one per snapshot
DELETE FROM upstream_dv_multi_snap WHERE id = 0;
SELECT max(snapshot_id) AS v_d1 FROM ducklake.ducklake_snapshot \gset
DELETE FROM upstream_dv_multi_snap WHERE id = 1;
SELECT max(snapshot_id) AS v_d2 FROM ducklake.ducklake_snapshot \gset
DELETE FROM upstream_dv_multi_snap WHERE id = 2;
SELECT max(snapshot_id) AS v_d3 FROM ducklake.ducklake_snapshot \gset
-- exactly one active delete file: puffin, cardinality of the latest cumulative blob, spanning d1..d3
SELECT count(*) FROM ducklake.ducklake_delete_file WHERE table_id = :tid AND end_snapshot IS NULL;
SELECT format, delete_count, begin_snapshot = :v_d1 AS begins_at_d1, partial_max = :v_d3 AS partial_max_is_d3
FROM ducklake.ducklake_delete_file WHERE table_id = :tid AND end_snapshot IS NULL;
SELECT count(*), min(id) FROM upstream_dv_multi_snap;
-- per-snapshot time travel reads the right cumulative blob
SELECT count(*), min(r['id']::integer) FROM ducklake.time_travel('upstream_dv_multi_snap'::regclass, :v_create) r;
SELECT count(*), min(r['id']::integer) FROM ducklake.time_travel('upstream_dv_multi_snap'::regclass, :v_d1) r;
SELECT count(*), min(r['id']::integer) FROM ducklake.time_travel('upstream_dv_multi_snap'::regclass, :v_d2) r;
SELECT count(*), min(r['id']::integer) FROM ducklake.time_travel('upstream_dv_multi_snap'::regclass, :v_d3) r;
-- deletion scan over the full history: each row reports its own delete snapshot
SELECT r['id']::integer AS id, r['snapshot_id']::bigint = :v_d1 + r['id']::integer AS own_snapshot
FROM ducklake.table_deletions('upstream_dv_multi_snap'::regclass, :v_create, :v_d3) r ORDER BY 1;
-- deletion scan excluding the earliest blob
SELECT r['id']::integer AS id
FROM ducklake.table_deletions('upstream_dv_multi_snap'::regclass, :v_d2, :v_d3) r ORDER BY 1;
-- after cleanup the superseded puffin files are gone, leaving one delete file
SELECT ducklake.raw_query($$ CALL ducklake_cleanup_old_files('pgducklake', cleanup_all => true) $$);
SELECT count(*) FROM ducklake.ducklake_delete_file WHERE table_id = :tid;
SELECT count(*) FROM ducklake.ducklake_files_scheduled_for_deletion;
SELECT count(*), min(id) FROM upstream_dv_multi_snap;
DROP TABLE upstream_dv_multi_snap;
CALL ducklake.set_option('write_deletion_vectors', false);
