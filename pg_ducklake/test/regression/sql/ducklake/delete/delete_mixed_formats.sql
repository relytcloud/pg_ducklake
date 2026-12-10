-- Upstream: test/sql/delete/delete_mixed_formats.test
-- One table whose delete history alternates between puffin and parquet delete files.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_delete_mixed USING ducklake AS
SELECT i AS id FROM generate_series(0, 99) AS g(i);
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_delete_mixed' AND end_snapshot IS NULL \gset
SELECT max(snapshot_id) AS v_create FROM ducklake.ducklake_snapshot \gset
-- Delete 1 writes a bare deletion vector.
CALL ducklake.set_option('write_deletion_vectors', true);
DELETE FROM upstream_delete_mixed WHERE id < 10;
SELECT max(snapshot_id) AS v1 FROM ducklake.ducklake_snapshot \gset
SELECT format, delete_count, footer_size FROM ducklake.ducklake_delete_file
WHERE table_id = :tid AND end_snapshot IS NULL;
-- Delete 2 reads the deletion vector and writes a parquet delete file.
CALL ducklake.set_option('write_deletion_vectors', false);
DELETE FROM upstream_delete_mixed WHERE id >= 10 AND id < 20;
SELECT max(snapshot_id) AS v2 FROM ducklake.ducklake_snapshot \gset
SELECT format, delete_count FROM ducklake.ducklake_delete_file
WHERE table_id = :tid AND end_snapshot IS NULL;
-- Delete 3 reads the parquet delete file and writes a multi-blob deletion vector.
CALL ducklake.set_option('write_deletion_vectors', true);
DELETE FROM upstream_delete_mixed WHERE id >= 20 AND id < 30;
SELECT max(snapshot_id) AS v3 FROM ducklake.ducklake_snapshot \gset
SELECT format, delete_count, footer_size > 0 AS has_footer FROM ducklake.ducklake_delete_file
WHERE table_id = :tid AND end_snapshot IS NULL;
SELECT count(*), min(id) FROM upstream_delete_mixed;
-- Time travel survives every format switch.
SELECT count(*) FROM ducklake.time_travel('upstream_delete_mixed'::regclass, :v_create);
SELECT count(*), min(r['id']::bigint) FROM ducklake.time_travel('upstream_delete_mixed'::regclass, :v1) AS r;
SELECT count(*), min(r['id']::bigint) FROM ducklake.time_travel('upstream_delete_mixed'::regclass, :v2) AS r;
SELECT count(*), min(r['id']::bigint) FROM ducklake.time_travel('upstream_delete_mixed'::regclass, :v3) AS r;
DROP TABLE upstream_delete_mixed;
CALL ducklake.set_option('write_deletion_vectors', false);
