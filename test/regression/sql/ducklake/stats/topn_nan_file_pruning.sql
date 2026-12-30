-- Upstream: test/sql/stats/topn_nan_file_pruning.test
-- Adapted: threads is engine-wide, so it is set for the database and the worker is restarted.
-- Top-N dynamic filters keep files with NaN, which their max leaves out.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE PROCEDURE upstream_topn_nan_restart_worker() LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_terminate_backend(worker_pid) FROM ducklake.worker_stats();
  WHILE EXISTS (SELECT 1 FROM ducklake.worker_stats() WHERE worker_pid IS NOT NULL) LOOP
    PERFORM pg_sleep(0.01);
  END LOOP;
END $$;
ALTER DATABASE :"DBNAME" SET ducklake.worker_duckdb_settings = 'threads = 1';
CALL upstream_topn_nan_restart_worker();
SELECT ducklake.raw_query('SET read_ahead_depth = 0');
-- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
CREATE FUNCTION upstream_topn_nan_plan(q text, pat text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE line text; plan text;
BEGIN
  FOR i IN 1..2 LOOP
    plan := '';
    FOR line IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) ' || q LOOP
      plan := plan || line || E'\n';
    END LOOP;
  END LOOP;
  RETURN substring(plan from pat);
END $$;
CREATE TABLE upstream_topn_nan (id integer, d double precision, f real) USING ducklake;
INSERT INTO upstream_topn_nan VALUES (1, 100.0, 100.0);
INSERT INTO upstream_topn_nan VALUES (2, 'NaN', 'NaN'), (3, 1.0, 1.0);
SELECT d FROM upstream_topn_nan ORDER BY d DESC NULLS LAST LIMIT 1;
SELECT f FROM upstream_topn_nan ORDER BY f DESC NULLS LAST LIMIT 1;
SELECT id FROM upstream_topn_nan ORDER BY d DESC NULLS LAST LIMIT 2;
SELECT d FROM upstream_topn_nan ORDER BY d ASC LIMIT 1;
-- Files without NaN are still skipped.
CREATE TABLE upstream_topn_nan_p (id integer, d double precision) USING ducklake;
INSERT INTO upstream_topn_nan_p SELECT i, 100.0 FROM generate_series(0, 4) AS g(i);
INSERT INTO upstream_topn_nan_p SELECT i, 1.0 FROM generate_series(0, 6) AS g(i);
SELECT upstream_topn_nan_plan(
  'SELECT d FROM upstream_topn_nan_p ORDER BY d DESC NULLS LAST LIMIT 1', 'Total Files Skipped: \d+');
SELECT d FROM upstream_topn_nan_p ORDER BY d DESC NULLS LAST LIMIT 1;
DROP FUNCTION upstream_topn_nan_plan;
DROP TABLE upstream_topn_nan;
DROP TABLE upstream_topn_nan_p;
ALTER DATABASE :"DBNAME" RESET ducklake.worker_duckdb_settings;
CALL upstream_topn_nan_restart_worker();
DROP PROCEDURE upstream_topn_nan_restart_worker;
