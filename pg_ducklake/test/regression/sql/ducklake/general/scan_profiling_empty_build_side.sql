-- Upstream: test/sql/general/scan_profiling_empty_build_side.test
-- Profiler finalize of a DuckLake scan whose pipeline is cut short by an empty join build side.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_scan_profiling (i integer, j integer) USING ducklake;
CREATE TABLE upstream_scan_profiling_empty (i integer) USING ducklake;
-- one parquet file per insert
SELECT format('INSERT INTO upstream_scan_profiling SELECT g, %s FROM generate_series(0, 2047) AS g', k)
FROM generate_series(0, 31) AS k \gexec
SELECT count(*) AS files FROM ducklake.list_files('upstream_scan_profiling'::regclass);

SELECT ducklake.raw_query($$PRAGMA enable_profiling = 'no_output'$$);
SELECT ducklake.raw_query($$SET threads = 32$$);
SELECT count(*) FROM upstream_scan_profiling;
SELECT count(*) FROM upstream_scan_profiling WHERE i IN (SELECT i FROM upstream_scan_profiling_empty);
SELECT count(ducklake.raw_query($$SELECT count(*) FROM pgducklake.public.upstream_scan_profiling WHERE i IN (SELECT i FROM pgducklake.public.upstream_scan_profiling_empty)$$)::text) AS runs
FROM generate_series(1, 20);
SELECT count(*) FROM upstream_scan_profiling WHERE i IN (SELECT i FROM upstream_scan_profiling_empty);
SELECT ducklake.raw_query($$PRAGMA disable_profiling$$);
SELECT ducklake.raw_query($$RESET threads$$);

DROP TABLE upstream_scan_profiling_empty;
DROP TABLE upstream_scan_profiling;
