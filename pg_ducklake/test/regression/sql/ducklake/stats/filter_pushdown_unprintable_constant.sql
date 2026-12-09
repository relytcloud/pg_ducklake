-- Upstream: test/sql/stats/filter_pushdown_unprintable_constant.test
-- A year() filter without bounds skips file pruning instead of failing the query.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_unprintable_constant (ts timestamp) USING ducklake;
SELECT count(*) FROM upstream_unprintable_constant WHERE date_part('year', ts) < 2002;
INSERT INTO upstream_unprintable_constant SELECT timestamp '2001-01-01' FROM generate_series(1, 20);
UPDATE upstream_unprintable_constant SET ts = NULL WHERE true;
SELECT count(*) FROM upstream_unprintable_constant WHERE date_part('year', ts) < 2002;
DELETE FROM upstream_unprintable_constant WHERE date_part('year', ts) < 2002;
SELECT count(*) FROM upstream_unprintable_constant;
DROP TABLE upstream_unprintable_constant;
