-- Upstream: test/sql/add_files/add_files_name_map_cleanup_after_reattach.test
-- Expiring the snapshots of a dropped table removes its name maps, also when they were never loaded.
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_name_map_cleanup
\! mkdir -p /tmp/pg_ducklake_testdata/upstream_add_name_map_cleanup

CREATE TABLE upstream_add_name_map_cleanup (i integer) USING ducklake;
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_add_name_map_cleanup' AND end_snapshot IS NULL \gset
SELECT ducklake.raw_query($$ COPY (SELECT 42 AS i) TO '/tmp/pg_ducklake_testdata/upstream_add_name_map_cleanup/file.parquet' $$);
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_name_map_cleanup',
    '/tmp/pg_ducklake_testdata/upstream_add_name_map_cleanup/file.parquet', schema => 'public') $$);
SELECT * FROM upstream_add_name_map_cleanup;
SELECT count(*) FROM ducklake.ducklake_name_mapping
WHERE mapping_id IN (SELECT mapping_id FROM ducklake.ducklake_column_mapping WHERE table_id = :tid);
SELECT mapping_id AS mid FROM ducklake.ducklake_column_mapping WHERE table_id = :tid \gset

CALL ducklake.recycle_ddb();
DROP TABLE upstream_add_name_map_cleanup;
SELECT * FROM ducklake.query($$
  SELECT count(*) > 0 AS expired FROM ducklake_expire_snapshots('pgducklake', older_than => now()) $$);
SELECT count(*) FROM ducklake.ducklake_name_mapping WHERE mapping_id = :mid;
SELECT count(*) FROM ducklake.ducklake_column_mapping WHERE table_id = :tid;
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_name_map_cleanup
