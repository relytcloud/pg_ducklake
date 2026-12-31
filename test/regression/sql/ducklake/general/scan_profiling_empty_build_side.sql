-- Upstream: test/sql/general/scan_profiling_empty_build_side.test
-- Adapted: threads is engine-wide, so it is set for the database and the worker is restarted.
-- Profiler finalize of a DuckLake scan whose pipeline is cut short by an empty join build side.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_scan_profiling (i integer, j integer) USING ducklake;
CREATE TABLE upstream_scan_profiling_empty (i integer) USING ducklake;
-- one parquet file per insert
SELECT format('INSERT INTO upstream_scan_profiling SELECT g, %s FROM generate_series(0, 2047) AS g', k)
FROM generate_series(0, 31) AS k \gexec
SELECT count(*) AS files FROM ducklake.list_files('upstream_scan_profiling'::regclass);

CREATE PROCEDURE upstream_scan_profiling_restart_worker() LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_terminate_backend(worker_pid) FROM ducklake.worker_stats();
  WHILE EXISTS (SELECT 1 FROM ducklake.worker_stats() WHERE worker_pid IS NOT NULL) LOOP
    PERFORM pg_sleep(0.01);
  END LOOP;
END $$;
ALTER DATABASE :"DBNAME" SET ducklake.worker_duckdb_settings = 'threads = 32';
CALL upstream_scan_profiling_restart_worker();
SELECT ducklake.raw_query($$PRAGMA enable_profiling = 'no_output'$$);
SELECT count(*) FROM upstream_scan_profiling;
SELECT count(*) FROM upstream_scan_profiling WHERE i IN (SELECT i FROM upstream_scan_profiling_empty);
SELECT count(ducklake.raw_query($$SELECT count(*) FROM pgducklake.public.upstream_scan_profiling WHERE i IN (SELECT i FROM pgducklake.public.upstream_scan_profiling_empty)$$)::text) AS runs
FROM generate_series(1, 20);
SELECT count(*) FROM upstream_scan_profiling WHERE i IN (SELECT i FROM upstream_scan_profiling_empty);
SELECT ducklake.raw_query($$PRAGMA disable_profiling$$);
ALTER DATABASE :"DBNAME" RESET ducklake.worker_duckdb_settings;
CALL upstream_scan_profiling_restart_worker();
DROP PROCEDURE upstream_scan_profiling_restart_worker;

DROP TABLE upstream_scan_profiling_empty;
DROP TABLE upstream_scan_profiling;
