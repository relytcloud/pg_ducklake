-- Upstream: test/sql/stats/topn_file_pruning_missing_stats.test
-- Adapted: threads is engine-wide, so it is set for the database and the worker is restarted.
-- Top-N dynamic filters keep files that have no min/max stats for the ordered column.
CALL ducklake.set_option('data_inlining_row_limit', 0);
-- One thread without read-ahead opens each file after the previous one is scanned.
CREATE PROCEDURE upstream_topn_missing_stats_restart_worker() LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_terminate_backend(worker_pid) FROM ducklake.worker_stats();
  WHILE EXISTS (SELECT 1 FROM ducklake.worker_stats() WHERE worker_pid IS NOT NULL) LOOP
    PERFORM pg_sleep(0.01);
  END LOOP;
END $$;
ALTER DATABASE :"DBNAME" SET ducklake.worker_duckdb_settings = 'threads = 1';
CALL upstream_topn_missing_stats_restart_worker();
SELECT ducklake.raw_query('SET read_ahead_depth = 0');
-- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
CREATE FUNCTION upstream_topn_missing_stats_plan(q text, pat text) RETURNS text LANGUAGE plpgsql AS $$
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
CREATE TABLE upstream_topn_missing_stats (id integer) USING ducklake;
INSERT INTO upstream_topn_missing_stats SELECT i FROM generate_series(0, 4) AS g(i);
ALTER TABLE upstream_topn_missing_stats ADD COLUMN hi integer DEFAULT 1000;
ALTER TABLE upstream_topn_missing_stats ADD COLUMN lo integer DEFAULT -1000;
INSERT INTO upstream_topn_missing_stats SELECT i, i * 10, i * 10 FROM generate_series(5, 9) AS g(i);
SELECT hi FROM upstream_topn_missing_stats ORDER BY hi DESC NULLS LAST LIMIT 1;
SELECT lo FROM upstream_topn_missing_stats ORDER BY lo ASC LIMIT 1;
SELECT upstream_topn_missing_stats_plan(
  'SELECT hi FROM upstream_topn_missing_stats ORDER BY hi DESC NULLS LAST LIMIT 1', 'Total Files Read: \d+');
DROP FUNCTION upstream_topn_missing_stats_plan;
DROP TABLE upstream_topn_missing_stats;
ALTER DATABASE :"DBNAME" RESET ducklake.worker_duckdb_settings;
CALL upstream_topn_missing_stats_restart_worker();
DROP PROCEDURE upstream_topn_missing_stats_restart_worker;
