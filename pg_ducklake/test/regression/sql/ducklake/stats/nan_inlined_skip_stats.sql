-- Upstream: test/sql/stats/nan_inlined_skip_stats.test
-- Inlined rows without column stats give unknown bounds, so a comparison over a derived value is not folded.
CREATE TABLE upstream_nan_skip_stats_f (x real) USING ducklake;
CREATE TABLE upstream_nan_skip_stats_d (x double precision) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_nan_skip_stats_f'::regclass);
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_nan_skip_stats_d'::regclass);
CALL ducklake.set_option('skip_stats_columns', 'x', 'upstream_nan_skip_stats_f'::regclass);
CALL ducklake.set_option('skip_stats_columns', 'x', 'upstream_nan_skip_stats_d'::regclass);
INSERT INTO upstream_nan_skip_stats_f VALUES (1), (2), (NULL);
INSERT INTO upstream_nan_skip_stats_d VALUES (1), (2), (NULL);
SELECT sum(CASE WHEN v > 1 THEN 1 ELSE 0 END) FROM (SELECT coalesce(x, 0) AS v FROM upstream_nan_skip_stats_f) s;
SELECT sum(CASE WHEN v > 1 THEN 1 ELSE 0 END) FROM (SELECT coalesce(x, 0) AS v FROM upstream_nan_skip_stats_d) s;
DROP TABLE upstream_nan_skip_stats_f;
DROP TABLE upstream_nan_skip_stats_d;
