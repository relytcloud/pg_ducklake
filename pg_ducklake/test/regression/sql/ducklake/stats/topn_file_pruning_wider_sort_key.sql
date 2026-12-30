-- Upstream: test/sql/stats/topn_file_pruning_wider_sort_key.test
-- Adapted: threads is engine-wide, so it is set for the database and the worker is restarted.
-- Top-N dynamic filters on a column widened to the sort key type keep files when the boundary is out of range.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE PROCEDURE upstream_topn_wider_restart_worker() LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_terminate_backend(worker_pid) FROM ducklake.worker_stats();
  WHILE EXISTS (SELECT 1 FROM ducklake.worker_stats() WHERE worker_pid IS NOT NULL) LOOP
    PERFORM pg_sleep(0.01);
  END LOOP;
END $$;
ALTER DATABASE :"DBNAME" SET ducklake.worker_duckdb_settings = 'threads = 1';
CALL upstream_topn_wider_restart_worker();
SELECT ducklake.raw_query('SET read_ahead_depth = 0');
CREATE TABLE upstream_topn_wider_big (v bigint) USING ducklake;
INSERT INTO upstream_topn_wider_big VALUES (5000000000), (6000000000);
CREATE TABLE upstream_topn_wider_small (i integer) USING ducklake;
INSERT INTO upstream_topn_wider_small SELECT x FROM generate_series(0, 99) AS g(x);
INSERT INTO upstream_topn_wider_small SELECT x FROM generate_series(100, 199) AS g(x);
SELECT v FROM (SELECT v FROM upstream_topn_wider_big UNION ALL SELECT i::bigint AS v FROM upstream_topn_wider_small) u
ORDER BY v ASC LIMIT 2;
SELECT v FROM (SELECT v FROM upstream_topn_wider_big UNION ALL SELECT i::bigint AS v FROM upstream_topn_wider_small) u
ORDER BY v DESC NULLS LAST LIMIT 2;
DROP TABLE upstream_topn_wider_big;
DROP TABLE upstream_topn_wider_small;
ALTER DATABASE :"DBNAME" RESET ducklake.worker_duckdb_settings;
CALL upstream_topn_wider_restart_worker();
DROP PROCEDURE upstream_topn_wider_restart_worker;
