-- Upstream: test/sql/stats/timetz_table_stats_order.test
-- The table stats of a timetz column order its values by instant, as ORDER BY does.
-- Bounds are compared as UTC times: timetz values written from PostgreSQL are stored with a +00 offset.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_timetz_stats (c timetz) USING ducklake;
CREATE FUNCTION upstream_timetz_stats_bounds() RETURNS TABLE (min_utc time, max_utc time)
LANGUAGE sql AS $$
  SELECT (s.min_value::timetz AT TIME ZONE 'UTC')::time, (s.max_value::timetz AT TIME ZONE 'UTC')::time
  FROM ducklake.ducklake_table_column_stats s JOIN ducklake.ducklake_table t USING (table_id)
  WHERE t.table_name = 'upstream_timetz_stats' AND t.end_snapshot IS NULL
$$;
-- 20:00, 18:00, and 21:00 UTC.
INSERT INTO upstream_timetz_stats VALUES ('20:00:00+00'), ('23:00:00+05'), ('12:00:00-09');
SELECT * FROM upstream_timetz_stats_bounds();
SELECT (min(c) AT TIME ZONE 'UTC')::time AS first_utc, (max(c) AT TIME ZONE 'UTC')::time AS last_utc
FROM upstream_timetz_stats;
-- 22:00 UTC.
INSERT INTO upstream_timetz_stats VALUES ('13:00:00-09');
SELECT * FROM upstream_timetz_stats_bounds();
SELECT * FROM ducklake.flush_inlined_data('upstream_timetz_stats'::regclass);
-- A file of 18:30 UTC, whose stats the Parquet writer stores in UTC.
INSERT INTO upstream_timetz_stats SELECT '23:30:00+05'::timetz FROM generate_series(1, 20);
SELECT * FROM upstream_timetz_stats_bounds();
DROP FUNCTION upstream_timetz_stats_bounds;
DROP TABLE upstream_timetz_stats;
CALL ducklake.set_option('data_inlining_row_limit', 0);
