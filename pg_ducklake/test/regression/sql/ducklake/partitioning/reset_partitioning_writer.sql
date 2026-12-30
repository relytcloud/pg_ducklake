-- Upstream: test/sql/partitioning/reset_partitioning_writer.test
-- Adapted: threads is engine-wide, so it is set for the database and the worker is restarted.
CREATE PROCEDURE upstream_reset_part_writer_restart_worker() LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_terminate_backend(worker_pid) FROM ducklake.worker_stats();
  WHILE EXISTS (SELECT 1 FROM ducklake.worker_stats() WHERE worker_pid IS NOT NULL) LOOP
    PERFORM pg_sleep(0.01);
  END LOOP;
END $$;
ALTER DATABASE :"DBNAME" SET ducklake.worker_duckdb_settings = 'threads = 1';
CALL upstream_reset_part_writer_restart_worker();
SELECT ducklake.raw_query('SET partitioned_write_flush_threshold = 1');
CREATE TABLE upstream_reset_part_writer (i bigint) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_reset_part_writer'::regclass);
CALL ducklake.set_option('parquet_row_group_size', 122880, 'upstream_reset_part_writer'::regclass);
CALL ducklake.set_option('parquet_compression', 'uncompressed', 'upstream_reset_part_writer'::regclass);
CALL ducklake.set_option('parquet_version', 1, 'upstream_reset_part_writer'::regclass);
CALL ducklake.set_option('target_file_size', '4KB', 'upstream_reset_part_writer'::regclass);
CALL ducklake.set_partition('upstream_reset_part_writer'::regclass, 'i');
BEGIN;
CALL ducklake.reset_partition('upstream_reset_part_writer'::regclass);
INSERT INTO upstream_reset_part_writer SELECT g FROM generate_series(0, 4095) AS g;
COMMIT;
SELECT count(*), min(i), max(i) FROM upstream_reset_part_writer;
SELECT count(*) FROM ducklake.list_files('upstream_reset_part_writer'::regclass);
SELECT ducklake.raw_query('RESET partitioned_write_flush_threshold');
ALTER DATABASE :"DBNAME" RESET ducklake.worker_duckdb_settings;
CALL upstream_reset_part_writer_restart_worker();
DROP PROCEDURE upstream_reset_part_writer_restart_worker;
DROP TABLE upstream_reset_part_writer;
