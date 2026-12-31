-- Upstream: test/sql/stats/timestamptz_retype_committed_stats.test
-- Table stats written before a committed retype to timestamptz do not prune matching rows.
SET TimeZone = 'America/New_York';
CALL ducklake.recycle_ddb();
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_tstz_committed_files (id integer, v timestamp) USING ducklake;
INSERT INTO upstream_tstz_committed_files
SELECT i, timestamp '2020-06-15 12:00:00' + i * interval '1 second' FROM generate_series(0, 4095) AS g(i);
CREATE TABLE upstream_tstz_committed_inlined (v timestamp) USING ducklake;
INSERT INTO upstream_tstz_committed_inlined VALUES (timestamp '2020-06-15 12:00:00');
CREATE TABLE upstream_tstz_committed_dates (v date) USING ducklake;
INSERT INTO upstream_tstz_committed_dates SELECT date '2020-06-15' FROM generate_series(1, 4096);
ALTER TABLE upstream_tstz_committed_files ALTER COLUMN v TYPE timestamptz;
ALTER TABLE upstream_tstz_committed_inlined ALTER COLUMN v TYPE timestamptz;
ALTER TABLE upstream_tstz_committed_dates ALTER COLUMN v TYPE timestamptz;
SELECT count(*) FROM upstream_tstz_committed_files WHERE v > timestamptz '2020-06-15 13:08:15+00';
SELECT min(v), max(v) FROM upstream_tstz_committed_files;
SELECT count(*) FROM upstream_tstz_committed_inlined WHERE v = timestamptz '2020-06-15 12:00:00-04';
SELECT max(v) FROM upstream_tstz_committed_inlined;
SELECT count(*) FROM upstream_tstz_committed_dates WHERE v > timestamptz '2020-06-15 02:00:00+00';
SELECT min(v), max(v) FROM upstream_tstz_committed_dates;
-- Bounds with an offset that enclose the old bounds read as UTC.
INSERT INTO upstream_tstz_committed_files
VALUES (0, timestamptz '2020-06-15 11:00:00+00'), (0, timestamptz '2020-06-15 14:00:00+00');
SELECT count(*) FROM upstream_tstz_committed_files WHERE v > timestamptz '2020-06-15 15:00:00+00';
SELECT min(v), max(v) FROM upstream_tstz_committed_files;
INSERT INTO upstream_tstz_committed_inlined
VALUES (timestamptz '2020-06-15 11:00:00+00'), (timestamptz '2020-06-15 14:00:00+00');
SELECT count(*) FROM upstream_tstz_committed_inlined WHERE v > timestamptz '2020-06-15 15:00:00+00';
SELECT max(v) FROM upstream_tstz_committed_inlined;
DROP TABLE upstream_tstz_committed_files;
DROP TABLE upstream_tstz_committed_inlined;
DROP TABLE upstream_tstz_committed_dates;
CALL ducklake.set_option('data_inlining_row_limit', 0);
RESET TimeZone;
