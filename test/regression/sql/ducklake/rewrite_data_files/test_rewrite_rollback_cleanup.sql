-- Upstream: test/sql/rewrite_data_files/test_rewrite_rollback_cleanup.test
-- Adapted: threads is engine-wide, so it is set for the database and the worker is restarted.
-- Rolling back a rotated rewrite removes its output files, no orphans left on disk.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CALL ducklake.set_option('rewrite_delete_threshold', 0);
CREATE PROCEDURE upstream_rewrite_rollback_restart_worker() LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_terminate_backend(worker_pid) FROM ducklake.worker_stats();
  WHILE EXISTS (SELECT 1 FROM ducklake.worker_stats() WHERE worker_pid IS NOT NULL) LOOP
    PERFORM pg_sleep(0.01);
  END LOOP;
END $$;
ALTER DATABASE :"DBNAME" SET ducklake.worker_duckdb_settings = 'threads = 1';
CALL upstream_rewrite_rollback_restart_worker();
CREATE TABLE upstream_rewrite_rollback (id bigint, payload text) USING ducklake;
CALL ducklake.set_option('parquet_compression', 'uncompressed', 'upstream_rewrite_rollback'::regclass);
CALL ducklake.set_option('target_file_size', '512MB', 'upstream_rewrite_rollback'::regclass);
INSERT INTO upstream_rewrite_rollback SELECT i, repeat(md5(i::text), 4) FROM generate_series(0, 19999) AS g(i);
DELETE FROM upstream_rewrite_rollback WHERE id % 10 = 0;
SELECT ducklake.raw_query($$
    SET VARIABLE upstream_table_glob = (
        SELECT regexp_replace(data_file, '[^/]*$', '') || '*.parquet'
        FROM ducklake_list_files('pgducklake', 'upstream_rewrite_rollback', schema => 'public'))
$$);
-- On disk: one data file and one delete file.
SELECT * FROM ducklake.query($$ SELECT count(*) AS files_on_disk FROM glob(getvariable('upstream_table_glob')) $$);
CALL ducklake.set_option('parquet_row_group_size', '2000', 'upstream_rewrite_rollback'::regclass);
CALL ducklake.set_option('target_file_size', '64KB', 'upstream_rewrite_rollback'::regclass);
-- Run a rotated rewrite inside a transaction, then roll it back.
BEGIN;
SELECT sum(r['files_processed']::bigint) AS files_processed, sum(r['files_created']::bigint) AS files_created
FROM ducklake.rewrite_data_files('upstream_rewrite_rollback'::regclass) AS r;
ROLLBACK;
SELECT * FROM ducklake.query($$ SELECT count(*) AS files_on_disk FROM glob(getvariable('upstream_table_glob')) $$);
SELECT count(*) FROM upstream_rewrite_rollback;
-- A fresh rewrite still commits cleanly afterwards.
SELECT sum(r['files_processed']::bigint) AS files_processed, sum(r['files_created']::bigint) AS files_created
FROM ducklake.rewrite_data_files('upstream_rewrite_rollback'::regclass) AS r;
SELECT count(*) FROM upstream_rewrite_rollback;
SELECT ducklake.raw_query($$ RESET VARIABLE upstream_table_glob $$);
ALTER DATABASE :"DBNAME" RESET ducklake.worker_duckdb_settings;
CALL upstream_rewrite_rollback_restart_worker();
DROP PROCEDURE upstream_rewrite_rollback_restart_worker;
DROP TABLE upstream_rewrite_rollback;
DELETE FROM ducklake.ducklake_metadata
WHERE key IN ('parquet_compression', 'target_file_size', 'parquet_row_group_size') AND scope = 'table';
CALL ducklake.set_option('rewrite_delete_threshold', 0.95);
