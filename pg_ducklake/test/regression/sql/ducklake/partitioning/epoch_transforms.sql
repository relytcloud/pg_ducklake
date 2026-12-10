-- Upstream: test/sql/partitioning/epoch_transforms.test
-- Iceberg-style epoch_year/epoch_month/epoch_day/epoch_hour partition transforms.
-- The TIMESTAMP_NS table is omitted: PostgreSQL has no nanosecond timestamp type.
SET datestyle TO ISO;
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_epoch_tbl (id integer, ts timestamp, v text) USING ducklake;
CALL ducklake.set_partition('upstream_epoch_tbl'::regclass, 'epoch_year(ts)', 'epoch_month(ts)');
INSERT INTO upstream_epoch_tbl
SELECT i, TIMESTAMP '2020-01-01' + i * interval '1 hour', 'str_' || i FROM generate_series(0, 9999) AS g(i);
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_epoch_tbl' AND end_snapshot IS NULL \gset
-- epoch ordinals: 2020 = 50 years since 1970, 2020-01 = 600 months since 1970-01
SELECT extract(year FROM ts)::integer - 1970 AS epoch_year, count(*) FROM upstream_epoch_tbl GROUP BY 1 ORDER BY 1;
SELECT transform FROM ducklake.ducklake_partition_column WHERE table_id = :tid ORDER BY partition_key_index;
SELECT partition_key_index, min(partition_value::bigint), max(partition_value::bigint)
FROM ducklake.ducklake_file_partition_value WHERE table_id = :tid GROUP BY 1 ORDER BY 1;
SELECT DISTINCT substring(path from 'epoch_year=(-?[0-9]+)/')::integer AS epoch_year_part,
       substring(path from 'epoch_month=(-?[0-9]+)/')::integer AS epoch_month_part
FROM ducklake.ducklake_data_file WHERE table_id = :tid ORDER BY 1, 2;
SELECT count(*) FROM upstream_epoch_tbl WHERE ts >= TIMESTAMP '2021-01-01';
SELECT count(*) FROM upstream_epoch_tbl WHERE ts < TIMESTAMP '2020-02-01';
-- compaction merges files within epoch partitions and rebuilds the hive paths
INSERT INTO upstream_epoch_tbl
SELECT i, TIMESTAMP '2020-01-01' + i * interval '1 hour', 'str_' || i FROM generate_series(0, 9999) AS g(i);
SELECT count(*) AS merges, sum(r['files_processed']::bigint) AS files_processed, sum(r['files_created']::bigint) AS files_created
FROM ducklake.merge_adjacent_files('upstream_epoch_tbl'::regclass) r;
SELECT extract(year FROM ts)::integer - 1970 AS epoch_year, count(*) FROM upstream_epoch_tbl GROUP BY 1 ORDER BY 1;
SELECT count(*) FROM ducklake.ducklake_data_file WHERE table_id = :tid AND end_snapshot IS NULL;
SELECT DISTINCT substring(path from 'epoch_year=(-?[0-9]+)/')::integer AS epoch_year_part,
       substring(path from 'epoch_month=(-?[0-9]+)/')::integer AS epoch_month_part
FROM ducklake.ducklake_data_file WHERE table_id = :tid AND end_snapshot IS NULL ORDER BY 1, 2;

-- epoch_day() on DATE, including pre-1970 dates (negative ordinals) and NULL
CREATE TABLE upstream_epoch_days (id integer, dt date) USING ducklake;
CALL ducklake.set_partition('upstream_epoch_days'::regclass, 'epoch_day(dt)');
INSERT INTO upstream_epoch_days VALUES
 (1, DATE '1969-01-15'), (2, DATE '1969-12-31'), (3, DATE '1970-01-01'), (4, DATE '2020-01-01'), (5, NULL);
SELECT id, dt FROM upstream_epoch_days ORDER BY id;
SELECT pv.partition_value FROM ducklake.ducklake_file_partition_value pv JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_epoch_days' AND t.end_snapshot IS NULL ORDER BY pv.partition_value::bigint;
SELECT substring(f.path from 'epoch_day=([^/]+)/') AS epoch_day_part
FROM ducklake.ducklake_data_file f JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_epoch_days' AND t.end_snapshot IS NULL ORDER BY 1;
SELECT count(*) FROM upstream_epoch_days WHERE dt < DATE '1970-01-01';

-- epoch_hour() on TIMESTAMP, floored for pre-epoch values
CREATE TABLE upstream_epoch_hours (id integer, ts timestamp) USING ducklake;
CALL ducklake.set_partition('upstream_epoch_hours'::regclass, 'epoch_hour(ts)');
INSERT INTO upstream_epoch_hours VALUES
 (1, TIMESTAMP '1969-12-31 23:30:00'), (2, TIMESTAMP '1970-01-01 00:30:00'), (3, TIMESTAMP '2017-11-16 22:31:08');
SELECT pv.partition_value FROM ducklake.ducklake_file_partition_value pv JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_epoch_hours' AND t.end_snapshot IS NULL ORDER BY pv.partition_value::bigint;
SELECT id, ts FROM upstream_epoch_hours ORDER BY id;

-- calendar and epoch transforms can be mixed
CREATE TABLE upstream_epoch_mixed (id integer, ts timestamp) USING ducklake;
CALL ducklake.set_partition('upstream_epoch_mixed'::regclass, 'year(ts)', 'epoch_month(ts)');
INSERT INTO upstream_epoch_mixed VALUES (1, TIMESTAMP '2020-01-15 10:00:00'), (2, TIMESTAMP '2021-02-15 10:00:00');
SELECT pc.transform FROM ducklake.ducklake_partition_column pc JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_epoch_mixed' AND t.end_snapshot IS NULL ORDER BY pc.partition_key_index;
SELECT count(*) FROM ducklake.ducklake_data_file f JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_epoch_mixed' AND t.end_snapshot IS NULL AND f.path ~ '(^|/)year=2020/' AND f.path LIKE '%epoch_month=600/%';

-- the transform key name does not conflict with a column named epoch_year
CREATE TABLE upstream_epoch_conflict (ts timestamp, epoch_year integer) USING ducklake;
CALL ducklake.set_partition('upstream_epoch_conflict'::regclass, 'epoch_year(ts)', 'epoch_year');
INSERT INTO upstream_epoch_conflict VALUES (TIMESTAMP '2020-06-01', 7);
SELECT ts, epoch_year FROM upstream_epoch_conflict;
SELECT count(*) FROM ducklake.ducklake_data_file f JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_epoch_conflict' AND t.end_snapshot IS NULL AND f.path LIKE '%epoch_year=50/%'
  AND f.path LIKE '%epoch_year_epoch_year=7/%';

CALL ducklake.set_partition('upstream_epoch_tbl'::regclass, 'weeks(ts)');

-- partition evolution from a calendar to an epoch transform
CREATE TABLE upstream_epoch_evo (id integer, ts timestamp) USING ducklake;
CALL ducklake.set_partition('upstream_epoch_evo'::regclass, 'year(ts)');
INSERT INTO upstream_epoch_evo VALUES (1, TIMESTAMP '2020-06-01');
CALL ducklake.set_partition('upstream_epoch_evo'::regclass, 'epoch_year(ts)');
INSERT INTO upstream_epoch_evo VALUES (2, TIMESTAMP '2021-06-01');
SELECT id, ts FROM upstream_epoch_evo ORDER BY id;
SELECT pc.transform, pi.end_snapshot IS NULL AS active
FROM ducklake.ducklake_partition_info pi
JOIN ducklake.ducklake_partition_column pc USING (partition_id)
JOIN ducklake.ducklake_table t ON t.table_id = pi.table_id
WHERE t.table_name = 'upstream_epoch_evo' AND t.end_snapshot IS NULL ORDER BY pi.partition_id;
SELECT count(*) FILTER (WHERE f.path ~ '(^|/)year=2020/') AS calendar_dirs,
       count(*) FILTER (WHERE f.path LIKE '%epoch_year=51/%') AS epoch_dirs
FROM ducklake.ducklake_data_file f JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_epoch_evo' AND t.end_snapshot IS NULL;

-- epoch transform metadata survives a fresh DuckDB instance
CREATE TABLE upstream_epoch_reattach (dt date, v integer) USING ducklake;
CALL ducklake.set_partition('upstream_epoch_reattach'::regclass, 'epoch_month(dt)');
INSERT INTO upstream_epoch_reattach VALUES (DATE '2024-01-15', 1), (DATE '2024-02-10', 2), (DATE '2024-04-20', 3);
CALL ducklake.recycle_ddb();
SELECT dt, v FROM upstream_epoch_reattach ORDER BY v;
SELECT * FROM ducklake.get_partition('upstream_epoch_reattach'::regclass);
INSERT INTO upstream_epoch_reattach VALUES (DATE '2026-02-05', 4);
SELECT pv.partition_value FROM ducklake.ducklake_file_partition_value pv JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_epoch_reattach' AND t.end_snapshot IS NULL ORDER BY pv.partition_value::bigint;

DROP TABLE upstream_epoch_tbl, upstream_epoch_days, upstream_epoch_hours, upstream_epoch_mixed,
  upstream_epoch_conflict, upstream_epoch_evo, upstream_epoch_reattach;
