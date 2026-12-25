-- Upstream: test/sql/stats/prefix_range_file_pruning.test
-- Skip: PostgreSQL text cannot hold chr(0), so the case with a maximum truncated at an embedded NUL byte is omitted.
-- Adapted: threads and disabled_optimizers are engine-wide, so they are set for the database and the worker is restarted.
-- Join filters prune probe-side files by their stats.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE PROCEDURE upstream_prefix_range_restart_worker() LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_terminate_backend(worker_pid) FROM ducklake.worker_stats();
  WHILE EXISTS (SELECT 1 FROM ducklake.worker_stats() WHERE worker_pid IS NOT NULL) LOOP
    PERFORM pg_sleep(0.01);
  END LOOP;
END $$;
ALTER DATABASE :"DBNAME" SET ducklake.worker_duckdb_settings = $$threads = 1; disabled_optimizers = 'join_order,build_side_probe_side,compressed_materialization'$$;
CALL upstream_prefix_range_restart_worker();
SELECT ducklake.raw_query('SET dynamic_or_filter_threshold = 0');
-- Returns the files read by the scan of the given table; join children are rendered side by side.
CREATE FUNCTION upstream_prefix_range_files(tbl text, q text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE line text; pos integer; res text;
BEGIN
  -- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
  FOR i IN 1..2 LOOP
    pos := 0;
    res := NULL;
    FOR line IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) ' || q LOOP
      IF pos = 0 THEN
        pos := strpos(line, 'Table: pgducklake.public.' || tbl || ' ');
      ELSIF res IS NULL THEN
        res := substring(substr(line, pos) from '^Total Files Read: \d+');
      END IF;
    END LOOP;
  END LOOP;
  RETURN res;
END $$;
CREATE TABLE upstream_prefix_range_num (k bigint) USING ducklake;
INSERT INTO upstream_prefix_range_num SELECT i FROM generate_series(0, 99) AS g(i);
INSERT INTO upstream_prefix_range_num SELECT i FROM generate_series(100, 199) AS g(i);
INSERT INTO upstream_prefix_range_num SELECT i FROM generate_series(200, 299) AS g(i);
CREATE TABLE upstream_prefix_range_num_build (k bigint) USING ducklake;
INSERT INTO upstream_prefix_range_num_build VALUES (0), (299);
-- The build min/max spans every file, but the exact filter has no entries in the middle file.
SELECT upstream_prefix_range_files('upstream_prefix_range_num',
  'SELECT count(*) FROM upstream_prefix_range_num p JOIN upstream_prefix_range_num_build b ON p.k = b.k');
SELECT count(*) FROM upstream_prefix_range_num p JOIN upstream_prefix_range_num_build b ON p.k = b.k;
CREATE TABLE upstream_prefix_range_str (k text) USING ducklake;
INSERT INTO upstream_prefix_range_str SELECT 'a' || lpad(i::text, 3, '0') FROM generate_series(0, 99) AS g(i);
INSERT INTO upstream_prefix_range_str SELECT 'b' || lpad(i::text, 3, '0') FROM generate_series(0, 99) AS g(i);
INSERT INTO upstream_prefix_range_str SELECT 'c' || lpad(i::text, 3, '0') FROM generate_series(0, 99) AS g(i);
CREATE TABLE upstream_prefix_range_str_build (k text) USING ducklake;
INSERT INTO upstream_prefix_range_str_build VALUES ('a000'), ('c099');
SELECT upstream_prefix_range_files('upstream_prefix_range_str',
  'SELECT count(*) FROM upstream_prefix_range_str p JOIN upstream_prefix_range_str_build b ON p.k = b.k');
SELECT count(*) FROM upstream_prefix_range_str p JOIN upstream_prefix_range_str_build b ON p.k = b.k;
CREATE TABLE upstream_prefix_range_empty (k text) USING ducklake;
INSERT INTO upstream_prefix_range_empty VALUES (''), ('a099');
INSERT INTO upstream_prefix_range_empty SELECT 'b' || lpad(i::text, 3, '0') FROM generate_series(0, 99) AS g(i);
INSERT INTO upstream_prefix_range_empty SELECT 'c' || lpad(i::text, 3, '0') FROM generate_series(0, 99) AS g(i);
CREATE TABLE upstream_prefix_range_empty_build (k text) USING ducklake;
INSERT INTO upstream_prefix_range_empty_build VALUES ('b000'), ('c099');
SELECT upstream_prefix_range_files('upstream_prefix_range_empty',
  'SELECT count(*) FROM upstream_prefix_range_empty p JOIN upstream_prefix_range_empty_build b ON p.k = b.k');
SELECT count(*) FROM upstream_prefix_range_empty p JOIN upstream_prefix_range_empty_build b ON p.k = b.k;
INSERT INTO upstream_prefix_range_empty_build VALUES ('');
SELECT upstream_prefix_range_files('upstream_prefix_range_empty',
  'SELECT count(*) FROM upstream_prefix_range_empty p JOIN upstream_prefix_range_empty_build b ON p.k = b.k');
SELECT count(*) FROM upstream_prefix_range_empty p JOIN upstream_prefix_range_empty_build b ON p.k = b.k;
-- A file whose min/max are NULL has no usable stats and must be read.
CREATE TABLE upstream_prefix_range_null (k text) USING ducklake;
INSERT INTO upstream_prefix_range_null VALUES ('ab0a');
INSERT INTO upstream_prefix_range_null VALUES ('ac00');
CREATE TABLE upstream_prefix_range_null_build (k text) USING ducklake;
INSERT INTO upstream_prefix_range_null_build VALUES ('ab0a'), ('ab0d');
SELECT upstream_prefix_range_files('upstream_prefix_range_null',
  'SELECT count(*) FROM upstream_prefix_range_null p JOIN upstream_prefix_range_null_build b ON p.k = b.k');
INSERT INTO upstream_prefix_range_null VALUES (NULL);
SELECT upstream_prefix_range_files('upstream_prefix_range_null',
  'SELECT count(*) FROM upstream_prefix_range_null p JOIN upstream_prefix_range_null_build b ON p.k = b.k');
SELECT count(*) FROM upstream_prefix_range_null p JOIN upstream_prefix_range_null_build b ON p.k = b.k;
-- A missing stats row must retain the file because pruning is no longer provably safe.
DELETE FROM ducklake.ducklake_file_column_stats
WHERE data_file_id = (SELECT f.data_file_id FROM ducklake.ducklake_data_file f
                      JOIN ducklake.ducklake_table t USING (table_id)
                      WHERE t.table_name = 'upstream_prefix_range_num' AND t.end_snapshot IS NULL
                      ORDER BY f.data_file_id LIMIT 1 OFFSET 1);
SELECT upstream_prefix_range_files('upstream_prefix_range_num',
  'SELECT count(*) FROM upstream_prefix_range_num p JOIN upstream_prefix_range_num_build b ON p.k = b.k');
SELECT count(*) FROM upstream_prefix_range_num p JOIN upstream_prefix_range_num_build b ON p.k = b.k;
-- File pruning must not suppress an error raised by a narrowing cast in the original join.
CREATE TABLE upstream_prefix_range_cast (k bigint) USING ducklake;
INSERT INTO upstream_prefix_range_cast SELECT i FROM generate_series(0, 99) AS g(i);
INSERT INTO upstream_prefix_range_cast SELECT i FROM generate_series(100, 199) AS g(i);
INSERT INTO upstream_prefix_range_cast SELECT i FROM generate_series(200, 299) AS g(i);
INSERT INTO upstream_prefix_range_cast VALUES (3000000000);
CREATE TABLE upstream_prefix_range_cast_build (k integer) USING ducklake;
INSERT INTO upstream_prefix_range_cast_build VALUES (0), (299);
SELECT count(*) FROM upstream_prefix_range_cast p JOIN upstream_prefix_range_cast_build b ON p.k::integer = b.k
WHERE p.k <= 299;
\set VERBOSITY terse
SELECT count(*) FROM upstream_prefix_range_cast p JOIN upstream_prefix_range_cast_build b ON p.k::integer = b.k;
\set VERBOSITY default
DROP FUNCTION upstream_prefix_range_files;
DROP TABLE upstream_prefix_range_num, upstream_prefix_range_num_build, upstream_prefix_range_str,
  upstream_prefix_range_str_build, upstream_prefix_range_empty, upstream_prefix_range_empty_build,
  upstream_prefix_range_null, upstream_prefix_range_null_build, upstream_prefix_range_cast,
  upstream_prefix_range_cast_build;
ALTER DATABASE :"DBNAME" RESET ducklake.worker_duckdb_settings;
CALL upstream_prefix_range_restart_worker();
DROP PROCEDURE upstream_prefix_range_restart_worker;
