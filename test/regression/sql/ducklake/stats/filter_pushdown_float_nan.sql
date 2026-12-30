-- Upstream: test/sql/stats/filter_pushdown_float_nan.test
-- A <> filter on a double column must not prune a file that contains NaN.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_filter_float_nan (x double precision) USING ducklake;
INSERT INTO upstream_filter_float_nan VALUES (1.0), ('NaN');
SELECT count(*) FROM upstream_filter_float_nan WHERE x <> 1.0;
DROP TABLE upstream_filter_float_nan;
