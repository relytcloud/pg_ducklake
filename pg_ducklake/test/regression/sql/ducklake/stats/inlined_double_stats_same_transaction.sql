-- Upstream: test/sql/stats/inlined_double_stats_same_transaction.test
-- Inlined double inserts of one transaction merge their bounds without widening.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_inlined_double_stats (d double precision) USING ducklake;
BEGIN;
INSERT INTO upstream_inlined_double_stats VALUES (1.5);
INSERT INTO upstream_inlined_double_stats VALUES (0.1), (2.5);
COMMIT;
SELECT min(d), max(d) FROM upstream_inlined_double_stats;
SELECT d FROM upstream_inlined_double_stats WHERE d <= 0.1 OR d >= 2.5 ORDER BY d;
SELECT count(*) FROM upstream_inlined_double_stats WHERE d > 2.5;
DROP TABLE upstream_inlined_double_stats;
CALL ducklake.set_option('data_inlining_row_limit', 0);
