-- Upstream: test/sql/partitioning/partition_transform_column_types.test
-- TIMESTAMPTZ_NS/TIMESTAMP_NS have no PostgreSQL type; timestamptz and a date -> timestamp promotion stand in.
CREATE TABLE upstream_part_transform_types (c timestamptz, i integer, ts date, s text) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_part_transform_types'::regclass);
CALL ducklake.set_partition('upstream_part_transform_types'::regclass, 'year(s)');
CALL ducklake.set_partition('upstream_part_transform_types'::regclass, 'i', 'hour(i)');
-- nothing was stored
SELECT count(*) FROM ducklake.get_partition('upstream_part_transform_types'::regclass);
INSERT INTO upstream_part_transform_types VALUES (TIMESTAMPTZ '2024-01-15 12:30:00+00', 1, DATE '2024-01-15', 'a');
CALL ducklake.set_partition('upstream_part_transform_types'::regclass, 'year(ts)', 'bucket(4, c)', 'i');
INSERT INTO upstream_part_transform_types VALUES (TIMESTAMPTZ '2025-01-15 12:30:00+00', 2, DATE '2025-01-15', 'b');
-- promotions supported by the transform remain writable
ALTER TABLE upstream_part_transform_types ALTER COLUMN ts TYPE timestamp;
INSERT INTO upstream_part_transform_types VALUES (TIMESTAMPTZ '2026-01-15 12:30:00+00', 3, TIMESTAMP '2026-01-15 12:30:00', 'c');
SELECT count(*), sum(i) FROM upstream_part_transform_types;
SELECT * FROM ducklake.get_partition('upstream_part_transform_types'::regclass);
-- a supported promotion also works after a bucket key that starts a new spec
CREATE TABLE upstream_part_transform_b (ts date) USING ducklake;
CALL ducklake.set_partition('upstream_part_transform_b'::regclass, 'bucket(4, ts)', 'year(ts)');
ALTER TABLE upstream_part_transform_b ALTER COLUMN ts TYPE timestamp;
INSERT INTO upstream_part_transform_b VALUES (TIMESTAMP '2024-01-15 12:30:00');
SELECT * FROM upstream_part_transform_b;
DROP TABLE upstream_part_transform_types, upstream_part_transform_b;
