-- Upstream: test/sql/partitioning/epoch_transform_column_types.test
-- An epoch partition key on a column type the transform cannot compute is rejected.
-- TIMESTAMPTZ_NS/TIMESTAMP_S have no PostgreSQL type; timestamptz and timestamp stand in.
CREATE TABLE upstream_epoch_types (c timestamptz, i integer, s text) USING ducklake;
CALL ducklake.set_partition('upstream_epoch_types'::regclass, 'epoch_day(i)');
CALL ducklake.set_partition('upstream_epoch_types'::regclass, 'epoch_hour(s)');
CALL ducklake.set_partition('upstream_epoch_types'::regclass, 'epoch_day(c)');
INSERT INTO upstream_epoch_types VALUES (TIMESTAMPTZ '2024-01-15 12:30:00+00', 1, 'a');
SELECT count(*) FROM upstream_epoch_types;
-- a VARIANT column casts to a date, but not every value does
CREATE TABLE upstream_epoch_types_v (c ducklake.variant, k integer) USING ducklake;
CALL ducklake.set_partition('upstream_epoch_types_v'::regclass, 'epoch_day(c)');
CALL ducklake.set_partition('upstream_epoch_types_v'::regclass, 'epoch_year(c)');
SELECT count(*) FROM ducklake.get_partition('upstream_epoch_types_v'::regclass);
CREATE TABLE upstream_epoch_types_d (dt date, ts timestamp, k integer) USING ducklake;
CALL ducklake.set_partition('upstream_epoch_types_d'::regclass, 'epoch_month(dt)', 'epoch_hour(ts)');
INSERT INTO upstream_epoch_types_d VALUES (DATE '2024-01-15', TIMESTAMP '2024-01-15 12:00:00', 1);
SELECT count(*) >= 0 AS flushed FROM ducklake.flush_inlined_data('upstream_epoch_types_d'::regclass);
SELECT count(*) FROM upstream_epoch_types_d;
DROP TABLE upstream_epoch_types, upstream_epoch_types_v, upstream_epoch_types_d;
