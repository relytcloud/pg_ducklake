-- Upstream: test/sql/stats/topn_file_pruning_wider_sort_key.test
-- Top-N dynamic filters on a column widened to the sort key type keep files when the boundary is out of range.
CALL ducklake.set_option('data_inlining_row_limit', 0);
SELECT ducklake.raw_query('SET threads = 1');
SELECT ducklake.raw_query('SET read_ahead_depth = 0');
CREATE TABLE upstream_topn_wider_big (v bigint) USING ducklake;
INSERT INTO upstream_topn_wider_big VALUES (5000000000), (6000000000);
CREATE TABLE upstream_topn_wider_small (i integer) USING ducklake;
INSERT INTO upstream_topn_wider_small SELECT x FROM generate_series(0, 99) AS g(x);
INSERT INTO upstream_topn_wider_small SELECT x FROM generate_series(100, 199) AS g(x);
SELECT v FROM (SELECT v FROM upstream_topn_wider_big UNION ALL SELECT i::bigint AS v FROM upstream_topn_wider_small) u
ORDER BY v ASC LIMIT 2;
SELECT v FROM (SELECT v FROM upstream_topn_wider_big UNION ALL SELECT i::bigint AS v FROM upstream_topn_wider_small) u
ORDER BY v DESC NULLS LAST LIMIT 2;
DROP TABLE upstream_topn_wider_big;
DROP TABLE upstream_topn_wider_small;
