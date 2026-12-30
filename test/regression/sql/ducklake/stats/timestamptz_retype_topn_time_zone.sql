-- Upstream: test/sql/stats/timestamptz_retype_topn_time_zone.test
-- Skip: PostgreSQL has no TIMESTAMPTZ_NS type, so only the timestamptz daylight-saving case is kept.
-- Adapted: threads, async_threads and disabled_optimizers are engine-wide, so they are set for the database and the worker is restarted.
-- Top-N pruning does not skip files with stats written before a timestamp to timestamptz retype.
SET TimeZone = 'America/New_York';
CREATE PROCEDURE upstream_tstz_topn_restart_worker() LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_terminate_backend(worker_pid) FROM ducklake.worker_stats();
  WHILE EXISTS (SELECT 1 FROM ducklake.worker_stats() WHERE worker_pid IS NOT NULL) LOOP
    PERFORM pg_sleep(0.01);
  END LOOP;
END $$;
ALTER DATABASE :"DBNAME" SET ducklake.worker_duckdb_settings = $$threads = 1; async_threads = 1; disabled_optimizers = 'late_materialization'$$;
CALL upstream_tstz_topn_restart_worker();
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_tstz_topn_t (v timestamp) USING ducklake;
INSERT INTO upstream_tstz_topn_t
SELECT timestamp '2020-06-15 12:00:00' + i * interval '1 second' FROM generate_series(0, 4095) AS g(i);
CREATE TABLE upstream_tstz_topn_u (v timestamp) USING ducklake;
INSERT INTO upstream_tstz_topn_u
SELECT timestamp '2020-06-15 12:00:00' + i * interval '1 second' FROM generate_series(0, 4095) AS g(i);
BEGIN;
ALTER TABLE upstream_tstz_topn_t ALTER COLUMN v TYPE timestamptz;
ALTER TABLE upstream_tstz_topn_u ALTER COLUMN v TYPE timestamptz;
COMMIT;
SELECT 'INSERT INTO upstream_tstz_topn_t SELECT timestamptz ''2020-06-15 14:00:00+00'' + i * interval ''1 second'' FROM generate_series(0, 4095) AS g(i)'
FROM generate_series(1, 8) \gexec
SELECT 'INSERT INTO upstream_tstz_topn_u SELECT CASE WHEN i = 0 THEN timestamptz ''2020-06-15 18:00:00+00'' ELSE timestamptz ''2020-06-15 15:00:00+00'' + i * interval ''1 second'' END FROM generate_series(0, 4095) AS g(i)'
FROM generate_series(1, 4) \gexec
SELECT v FROM upstream_tstz_topn_t ORDER BY v DESC NULLS LAST LIMIT 1;
SELECT min(v) FROM (SELECT v FROM upstream_tstz_topn_u ORDER BY v DESC NULLS LAST LIMIT 50) s;
-- Timestamps in the hour skipped by daylight saving time.
CREATE TABLE upstream_tstz_topn_dst (v timestamp) USING ducklake;
INSERT INTO upstream_tstz_topn_dst
SELECT timestamp '2020-03-08 02:30:00' + i * interval '1 second' FROM generate_series(0, 4095) AS g(i);
ALTER TABLE upstream_tstz_topn_dst ALTER COLUMN v TYPE timestamptz;
SELECT 'INSERT INTO upstream_tstz_topn_dst SELECT CASE WHEN i % 2 = 0 THEN timestamptz ''2020-03-08 07:10:00+00'' ELSE timestamptz ''2020-03-08 07:45:00+00'' END FROM generate_series(0, 4095) AS g(i)'
FROM generate_series(1, 8) \gexec
SELECT (SELECT v FROM upstream_tstz_topn_dst ORDER BY v LIMIT 1) =
       (SELECT v FROM upstream_tstz_topn_dst ORDER BY extract(epoch FROM v) LIMIT 1) AS same_first;
SELECT (SELECT v FROM upstream_tstz_topn_dst ORDER BY v DESC NULLS LAST LIMIT 1) =
       (SELECT v FROM upstream_tstz_topn_dst ORDER BY extract(epoch FROM v) DESC NULLS LAST LIMIT 1) AS same_last;
DROP TABLE upstream_tstz_topn_t;
DROP TABLE upstream_tstz_topn_u;
DROP TABLE upstream_tstz_topn_dst;
RESET TimeZone;
ALTER DATABASE :"DBNAME" RESET ducklake.worker_duckdb_settings;
CALL upstream_tstz_topn_restart_worker();
DROP PROCEDURE upstream_tstz_topn_restart_worker;
