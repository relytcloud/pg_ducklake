-- Upstream: test/sql/partitioning/epoch_timestamptz.test
-- Epoch partition transforms on timestamptz do not depend on the session TimeZone.
-- The TIMESTAMPTZ_NS table is omitted: PostgreSQL has no nanosecond timestamptz type.
-- DuckDB picks up the session TimeZone when its instance starts, hence the recycle after each SET.
CREATE TABLE upstream_epoch_tstz (id integer, ts timestamptz) USING ducklake;
CALL ducklake.set_partition('upstream_epoch_tstz'::regclass, 'epoch_year(ts)');
CALL ducklake.set_option('data_inlining_row_limit', 0);
-- 2020-01-01 00:00:00+02 is 2019-12-31 22:00:00 UTC, i.e. year ordinal 49
SET TimeZone = 'UTC';
CALL ducklake.recycle_ddb();
INSERT INTO upstream_epoch_tstz SELECT i, TIMESTAMPTZ '2020-01-01 00:00:00+02' FROM generate_series(0, 11) AS g(i);
-- an inlined row flushed in another TimeZone
CALL ducklake.set_option('data_inlining_row_limit', 10);
SET TimeZone = 'America/Los_Angeles';
CALL ducklake.recycle_ddb();
SELECT * FROM ducklake.query($$ SELECT current_setting('TimeZone') AS duckdb_timezone $$);
INSERT INTO upstream_epoch_tstz VALUES (100, TIMESTAMPTZ '2020-01-01 00:00:00+02');
SELECT count(*) AS flushed FROM ducklake.flush_inlined_data('upstream_epoch_tstz'::regclass);
SELECT pv.partition_value, count(*) AS files
FROM ducklake.ducklake_file_partition_value pv JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_epoch_tstz' AND t.end_snapshot IS NULL GROUP BY 1 ORDER BY 1;
SELECT DISTINCT substring(f.path from 'epoch_year=(-?[0-9]+)/') AS epoch_year_dir
FROM ducklake.ducklake_data_file f JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_epoch_tstz' AND t.end_snapshot IS NULL;
SELECT count(*) FROM upstream_epoch_tstz;

-- hour granularity is the sharp check for UTC correctness
CREATE TABLE upstream_epoch_tstz_hours (id integer, ts timestamptz) USING ducklake;
CALL ducklake.set_partition('upstream_epoch_tstz_hours'::regclass, 'epoch_hour(ts)');
CALL ducklake.set_option('data_inlining_row_limit', 0);
-- 2019-12-31 22:00:00 UTC = hour ordinal 438286, regardless of the session TimeZone
INSERT INTO upstream_epoch_tstz_hours
SELECT i, TIMESTAMPTZ '2020-01-01 00:00:00+02' FROM generate_series(0, 11) AS g(i);
CALL ducklake.set_option('data_inlining_row_limit', 10);
SET TimeZone = 'UTC';
CALL ducklake.recycle_ddb();
INSERT INTO upstream_epoch_tstz_hours VALUES (100, TIMESTAMPTZ '2019-12-31 22:00:00+00');
SELECT count(*) AS flushed FROM ducklake.flush_inlined_data('upstream_epoch_tstz_hours'::regclass);
SELECT pv.partition_value, count(*) AS files
FROM ducklake.ducklake_file_partition_value pv JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_epoch_tstz_hours' AND t.end_snapshot IS NULL GROUP BY 1 ORDER BY 1;
SELECT count(*) FROM upstream_epoch_tstz_hours;

RESET TimeZone;
CALL ducklake.recycle_ddb();
DROP TABLE upstream_epoch_tstz, upstream_epoch_tstz_hours;
CALL ducklake.set_option('data_inlining_row_limit', 0);
