-- Upstream: test/sql/data_inlining/data_inlining_epoch_partitions.test
-- Data inlining with epoch partition transforms, including deletes before the flush.
CALL ducklake.set_option('data_inlining_row_limit', 1000);
CREATE TABLE upstream_inline_epoch (id integer, ts timestamp, v text) USING ducklake;
CALL ducklake.set_partition('upstream_inline_epoch'::regclass, 'epoch_year(ts)', 'epoch_month(ts)');
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_inline_epoch' AND end_snapshot IS NULL \gset
SELECT max(snapshot_id) AS v_start FROM ducklake.ducklake_snapshot \gset
INSERT INTO upstream_inline_epoch SELECT i, TIMESTAMP '2020-01-01' + i * interval '1 hour', 'str_' || i FROM generate_series(0, 999) AS g(i);
INSERT INTO upstream_inline_epoch SELECT i, TIMESTAMP '2020-01-01' + i * interval '1 hour', 'str_' || i FROM generate_series(1000, 1999) AS g(i);
INSERT INTO upstream_inline_epoch SELECT i, TIMESTAMP '2020-01-01' + i * interval '1 hour', 'str_' || i FROM generate_series(2000, 2999) AS g(i);
INSERT INTO upstream_inline_epoch SELECT i, TIMESTAMP '2020-01-01' + i * interval '1 hour', 'str_' || i FROM generate_series(3000, 3999) AS g(i);
INSERT INTO upstream_inline_epoch SELECT i, TIMESTAMP '2020-01-01' + i * interval '1 hour', 'str_' || i FROM generate_series(4000, 4999) AS g(i);
INSERT INTO upstream_inline_epoch SELECT i, TIMESTAMP '2020-01-01' + i * interval '1 hour', 'str_' || i FROM generate_series(5000, 5999) AS g(i);
INSERT INTO upstream_inline_epoch SELECT i, TIMESTAMP '2020-01-01' + i * interval '1 hour', 'str_' || i FROM generate_series(6000, 6999) AS g(i);
INSERT INTO upstream_inline_epoch SELECT i, TIMESTAMP '2020-01-01' + i * interval '1 hour', 'str_' || i FROM generate_series(7000, 7999) AS g(i);
INSERT INTO upstream_inline_epoch SELECT i, TIMESTAMP '2020-01-01' + i * interval '1 hour', 'str_' || i FROM generate_series(8000, 8999) AS g(i);
INSERT INTO upstream_inline_epoch SELECT i, TIMESTAMP '2020-01-01' + i * interval '1 hour', 'str_' || i FROM generate_series(9000, 9999) AS g(i);
SELECT max(snapshot_id) AS v_inserted FROM ducklake.ducklake_snapshot \gset
-- all data is inlined
SELECT count(*) FROM ducklake.ducklake_data_file WHERE table_id = :tid;
SELECT extract(year FROM ts)::integer - 1970 AS epoch_year, count(*), min(id), max(id)
FROM upstream_inline_epoch GROUP BY 1 ORDER BY 1;
-- delete some inlined rows before flushing
DELETE FROM upstream_inline_epoch WHERE id < 100;
SELECT count(*) FROM upstream_inline_epoch;
SELECT sum(r['rows_flushed']::bigint) AS rows_flushed FROM ducklake.flush_inlined_data('upstream_inline_epoch'::regclass) r;
SELECT extract(year FROM ts)::integer - 1970 AS epoch_year, count(*), min(id), max(id)
FROM upstream_inline_epoch GROUP BY 1 ORDER BY 1;
-- January 2020 (month ordinal 600) has 744 hours, 100 were deleted
SELECT count(*) FROM upstream_inline_epoch WHERE ts >= TIMESTAMP '2020-01-01' AND ts < TIMESTAMP '2020-02-01';
-- time travel before the delete still sees all rows
SELECT count(*) FROM ducklake.time_travel('upstream_inline_epoch'::regclass, :v_inserted);
SELECT count(*), min(r['id']::integer), max(r['id']::integer)
FROM ducklake.time_travel('upstream_inline_epoch'::regclass, :v_start + 2) r;
-- flushed files are hive partitioned by epoch ordinals
SELECT DISTINCT substring(path from 'epoch_year=(-?[0-9]+)/')::integer AS epoch_year_part,
       substring(path from 'epoch_month=(-?[0-9]+)/')::integer AS epoch_month_part
FROM ducklake.ducklake_data_file WHERE table_id = :tid ORDER BY 1, 2;
DROP TABLE upstream_inline_epoch;
CALL ducklake.set_option('data_inlining_row_limit', 0);
