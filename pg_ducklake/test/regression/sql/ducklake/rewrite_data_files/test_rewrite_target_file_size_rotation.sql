-- Upstream: test/sql/rewrite_data_files/test_rewrite_target_file_size_rotation.test
-- Adapted: threads is engine-wide, so it is set for the database and the worker is restarted.
-- Rewrite rotates an oversized file into target-sized files, preserving row ids.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CALL ducklake.set_option('rewrite_delete_threshold', 0);
CREATE PROCEDURE upstream_rewrite_rotation_restart_worker() LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_terminate_backend(worker_pid) FROM ducklake.worker_stats();
  WHILE EXISTS (SELECT 1 FROM ducklake.worker_stats() WHERE worker_pid IS NOT NULL) LOOP
    PERFORM pg_sleep(0.01);
  END LOOP;
END $$;
ALTER DATABASE :"DBNAME" SET ducklake.worker_duckdb_settings = 'threads = 1';
CALL upstream_rewrite_rotation_restart_worker();
CREATE TABLE upstream_rewrite_rotation (id bigint, payload text) USING ducklake;
CALL ducklake.set_option('parquet_compression', 'uncompressed', 'upstream_rewrite_rotation'::regclass);
CALL ducklake.set_option('target_file_size', '512MB', 'upstream_rewrite_rotation'::regclass);
INSERT INTO upstream_rewrite_rotation SELECT i, repeat(md5(i::text), 4) FROM generate_series(0, 19999) AS g(i);
DELETE FROM upstream_rewrite_rotation WHERE id % 10 = 0;
-- Rewrite with a small target and fine row groups so the output rotates.
CALL ducklake.set_option('parquet_row_group_size', '2000', 'upstream_rewrite_rotation'::regclass);
CALL ducklake.set_option('target_file_size', '64KB', 'upstream_rewrite_rotation'::regclass);
SELECT sum(r['files_processed']::bigint) AS files_processed, sum(r['files_created']::bigint) AS files_created
FROM ducklake.rewrite_data_files('upstream_rewrite_rotation'::regclass) AS r;
SELECT sum(id), sum(ducklake.rowid()) FROM upstream_rewrite_rotation;
SELECT max(f.file_size_bytes) < 1000000 AS files_respect_target
FROM ducklake.ducklake_data_file f JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_rewrite_rotation' AND f.end_snapshot IS NULL;

-- With a partition.
CREATE TABLE upstream_rewrite_rotation_p (pk integer, id bigint, payload text) USING ducklake;
CALL ducklake.set_option('parquet_compression', 'uncompressed', 'upstream_rewrite_rotation_p'::regclass);
CALL ducklake.set_option('target_file_size', '512MB', 'upstream_rewrite_rotation_p'::regclass);
CALL ducklake.set_partition('upstream_rewrite_rotation_p'::regclass, 'pk');
INSERT INTO upstream_rewrite_rotation_p
SELECT i % 3, i, repeat(md5(i::text), 4) FROM generate_series(0, 29999) AS g(i);
DELETE FROM upstream_rewrite_rotation_p WHERE id % 10 = 0;
CALL ducklake.set_option('parquet_row_group_size', '2000', 'upstream_rewrite_rotation_p'::regclass);
CALL ducklake.set_option('target_file_size', '64KB', 'upstream_rewrite_rotation_p'::regclass);
-- Each of the 3 single-file partitions rotates into 3 files.
SELECT sum(r['files_processed']::bigint) AS files_processed, sum(r['files_created']::bigint) AS files_created
FROM ducklake.rewrite_data_files('upstream_rewrite_rotation_p'::regclass) AS r;
-- Exactly 3 files per partition, no partition mixing.
SELECT pv.partition_value, count(*)
FROM ducklake.ducklake_data_file df
JOIN ducklake.ducklake_file_partition_value pv ON df.data_file_id = pv.data_file_id
JOIN ducklake.ducklake_table t ON t.table_id = df.table_id
WHERE t.table_name = 'upstream_rewrite_rotation_p' AND df.end_snapshot IS NULL
GROUP BY pv.partition_value ORDER BY pv.partition_value;
SELECT sum(id), sum(ducklake.rowid()) FROM upstream_rewrite_rotation_p;
ALTER DATABASE :"DBNAME" RESET ducklake.worker_duckdb_settings;
CALL upstream_rewrite_rotation_restart_worker();
DROP PROCEDURE upstream_rewrite_rotation_restart_worker;
DROP TABLE upstream_rewrite_rotation;
DROP TABLE upstream_rewrite_rotation_p;
DELETE FROM ducklake.ducklake_metadata
WHERE key IN ('parquet_compression', 'target_file_size', 'parquet_row_group_size') AND scope = 'table';
CALL ducklake.set_option('rewrite_delete_threshold', 0.95);
