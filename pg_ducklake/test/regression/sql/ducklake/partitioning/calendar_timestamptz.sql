-- Upstream: test/sql/partitioning/calendar_timestamptz.test
-- The legacy DuckLake 1.0 catalog file part is omitted: a second lake cannot be attached.
-- DuckDB picks up the session TimeZone when its instance starts, hence the recycle after each SET.
CREATE TABLE upstream_calendar_tstz (id integer, ts timestamptz) USING ducklake;
CALL ducklake.set_partition('upstream_calendar_tstz'::regclass, 'year(ts)', 'month(ts)', 'day(ts)', 'hour(ts)');
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_calendar_tstz'::regclass);
-- 2021-01-01 05:00 UTC is 2021-01-01 19:00 in Kiritimati and 2020-12-31 17:00 at GMT-12
SET TimeZone = 'UTC';
CALL ducklake.recycle_ddb();
INSERT INTO upstream_calendar_tstz VALUES (1, TIMESTAMPTZ '2021-01-01 05:00:00+00');
SET TimeZone = 'Pacific/Kiritimati';
CALL ducklake.recycle_ddb();
SELECT * FROM ducklake.query($$ SELECT current_setting('TimeZone') AS duckdb_timezone $$);
INSERT INTO upstream_calendar_tstz VALUES (2, TIMESTAMPTZ '2021-01-01 05:00:00+00');
SET TimeZone = 'Etc/GMT+12';
CALL ducklake.recycle_ddb();
INSERT INTO upstream_calendar_tstz VALUES (3, TIMESTAMPTZ '2021-01-01 05:00:00+00');
-- an inlined row flushed in another TimeZone
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_calendar_tstz'::regclass);
INSERT INTO upstream_calendar_tstz VALUES (4, TIMESTAMPTZ '2021-01-01 05:00:00+00');
SET TimeZone = 'America/Los_Angeles';
CALL ducklake.recycle_ddb();
SELECT count(*) AS flushed FROM ducklake.flush_inlined_data('upstream_calendar_tstz'::regclass);
SELECT count(*) AS files, array_agg(DISTINCT partition_values) AS partition_values
FROM (
  SELECT string_agg(pv.partition_value, ', ' ORDER BY pv.partition_key_index) AS partition_values
  FROM ducklake.ducklake_file_partition_value pv
  JOIN ducklake.ducklake_table t USING (table_id)
  WHERE t.table_name = 'upstream_calendar_tstz'
  GROUP BY pv.data_file_id
) s;
SELECT DISTINCT substring(df.path from 'year=.*hour=[0-9]+') AS partition_dir
FROM ducklake.ducklake_data_file df JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_calendar_tstz';
SET TimeZone = 'UTC';
CALL ducklake.recycle_ddb();
SELECT id, ts FROM upstream_calendar_tstz ORDER BY id;
RESET TimeZone;
CALL ducklake.recycle_ddb();
DROP TABLE upstream_calendar_tstz;
