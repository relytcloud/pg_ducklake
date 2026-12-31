-- Upstream: test/sql/stats/timestamptz_retype_infinite_bound.test
-- An infinite lower bound reads back after a retype to timestamptz while the finite upper bound without offset does not.
SET TimeZone = 'UTC';
CALL ducklake.recycle_ddb();
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_tstz_inf_bound (v timestamp) USING ducklake;
INSERT INTO upstream_tstz_inf_bound VALUES ('-infinity'), ('2020-06-15 12:00:00');
ALTER TABLE upstream_tstz_inf_bound ALTER COLUMN v TYPE timestamptz;
SELECT count(*) FROM upstream_tstz_inf_bound WHERE v > timestamptz '2020-01-01 00:00:00+00';
SELECT count(*) FROM upstream_tstz_inf_bound WHERE v < timestamptz '2020-01-01 00:00:00+00';
SELECT min(v), max(v) FROM upstream_tstz_inf_bound;
DROP TABLE upstream_tstz_inf_bound;
RESET TimeZone;
