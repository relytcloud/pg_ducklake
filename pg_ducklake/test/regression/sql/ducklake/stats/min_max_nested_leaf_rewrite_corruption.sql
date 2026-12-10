-- Upstream: test/sql/stats/min_max_nested_leaf_rewrite_corruption.test
-- Skip: PostgreSQL has no anonymous STRUCT or MAP column types, so the nested leaf is the element of an integer[] list.
-- Recomputing stats after rewriting deletes must keep the nested-leaf stats of files that are not rewritten.
CALL ducklake.set_option('data_inlining_row_limit', 100);
CREATE TABLE upstream_nested_leaf_rewrite (i integer, l integer[]) USING ducklake;
CALL ducklake.set_option('rewrite_delete_threshold', 0, 'upstream_nested_leaf_rewrite'::regclass);
-- File A holds the low range and is not rewritten.
INSERT INTO upstream_nested_leaf_rewrite SELECT x, ARRAY[x] FROM generate_series(1, 50) AS g(x);
SELECT * FROM ducklake.flush_inlined_data('upstream_nested_leaf_rewrite'::regclass);
-- File B holds the high range and gets a delete.
INSERT INTO upstream_nested_leaf_rewrite SELECT x, ARRAY[x] FROM generate_series(51, 100) AS g(x);
SELECT * FROM ducklake.flush_inlined_data('upstream_nested_leaf_rewrite'::regclass);
DELETE FROM upstream_nested_leaf_rewrite WHERE i = 75;
SELECT * FROM ducklake.rewrite_data_files('upstream_nested_leaf_rewrite'::regclass);
SELECT count(*) FROM upstream_nested_leaf_rewrite WHERE l[1] < 51;
SELECT count(*) FROM upstream_nested_leaf_rewrite WHERE l[1] = 10;
SELECT count(*) FROM upstream_nested_leaf_rewrite WHERE i < 51;
-- Every leaf keeps its full range, not the range of the rewritten file only.
SELECT c.column_name, s.min_value, s.max_value
FROM ducklake.ducklake_table_column_stats s
JOIN ducklake.ducklake_table t USING (table_id)
JOIN ducklake.ducklake_column c USING (table_id, column_id)
WHERE t.table_name = 'upstream_nested_leaf_rewrite' AND t.end_snapshot IS NULL AND c.end_snapshot IS NULL
ORDER BY s.column_id;
DROP TABLE upstream_nested_leaf_rewrite;
CALL ducklake.set_option('data_inlining_row_limit', 0);
