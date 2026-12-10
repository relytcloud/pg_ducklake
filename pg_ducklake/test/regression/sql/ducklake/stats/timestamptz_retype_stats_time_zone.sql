-- Upstream: test/sql/stats/timestamptz_retype_stats_time_zone.test
-- Skip: PostgreSQL has no TIMESTAMPTZ_NS type, so only the timestamptz daylight-saving case is kept.
-- File stats written before a timestamp to timestamptz retype do not prune matching rows.
CALL ducklake.set_option('data_inlining_row_limit', 0);
-- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
CREATE FUNCTION upstream_tstz_zone_plan(q text, pat text) RETURNS text LANGUAGE plpgsql AS $$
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
CREATE TABLE upstream_tstz_zone (id integer, v timestamp) USING ducklake;
INSERT INTO upstream_tstz_zone
SELECT i, timestamp '2020-06-15 12:00:00' + i * interval '1 second' FROM generate_series(0, 4095) AS g(i);
BEGIN;
ALTER TABLE upstream_tstz_zone ALTER COLUMN v TYPE timestamptz;
INSERT INTO upstream_tstz_zone
SELECT 100000 + i, timestamptz '2019-01-01 00:00:00+00' + i * interval '1 second' FROM generate_series(0, 4095) AS g(i);
COMMIT;
SET TimeZone = 'America/New_York';
CALL ducklake.recycle_ddb();
SELECT count(*) FROM upstream_tstz_zone WHERE v > timestamptz '2020-06-15 13:08:15+00';
SET TimeZone = 'Asia/Tokyo';
CALL ducklake.recycle_ddb();
SELECT count(*) FROM upstream_tstz_zone WHERE v < timestamptz '2020-06-15 05:00:00+00';
SELECT count(*) FROM upstream_tstz_zone WHERE v > timestamptz '2020-06-15 05:00:00+00';
SELECT upstream_tstz_zone_plan(
  $$SELECT count(*) FROM upstream_tstz_zone WHERE v > timestamptz '2020-01-01 00:00:00+00'$$,
  'Total Files Read: \d+');
-- Timestamps in the hour skipped by daylight saving time.
SET TimeZone = 'America/New_York';
CALL ducklake.recycle_ddb();
CREATE TABLE upstream_tstz_zone_dst (v timestamp) USING ducklake;
INSERT INTO upstream_tstz_zone_dst
SELECT timestamp '2020-03-08 02:30:00' + i * interval '1 second' FROM generate_series(0, 4095) AS g(i);
BEGIN;
ALTER TABLE upstream_tstz_zone_dst ALTER COLUMN v TYPE timestamptz;
INSERT INTO upstream_tstz_zone_dst VALUES (timestamptz '2020-03-08 09:00:00+00');
COMMIT;
CREATE TEMP TABLE upstream_tstz_zone_expected AS SELECT v FROM upstream_tstz_zone_dst;
SELECT (SELECT count(*) FROM upstream_tstz_zone_dst WHERE v < timestamptz '2020-03-08 07:20:00+00') =
       (SELECT count(*) FROM upstream_tstz_zone_expected WHERE v < timestamptz '2020-03-08 07:20:00+00') AS same_count;
DROP FUNCTION upstream_tstz_zone_plan;
DROP TABLE upstream_tstz_zone_expected;
DROP TABLE upstream_tstz_zone;
DROP TABLE upstream_tstz_zone_dst;
RESET TimeZone;
