-- Upstream: test/sql/stats/nested_column_stats.test
-- Skip: PostgreSQL has no anonymous STRUCT or MAP column types, and ducklake.variant values written from
-- PostgreSQL are not shredded per field; an integer[] list and an unshredded variant are kept.
-- File statistics of nested columns are only stored for their leaf columns.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_nested_col_stats (l integer[], v ducklake.variant) USING ducklake;
INSERT INTO upstream_nested_col_stats VALUES (ARRAY[1, 2], '{"a": 1}'), (NULL, NULL), (ARRAY[]::integer[], '{"a": 3}');
SELECT c.column_name, s.value_count, s.null_count, s.min_value, s.max_value
FROM ducklake.ducklake_file_column_stats s
JOIN ducklake.ducklake_column c USING (table_id, column_id)
JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_nested_col_stats' AND t.end_snapshot IS NULL
ORDER BY s.column_id;
SELECT count(*) FILTER (WHERE l IS NULL) AS null_lists, count(*) FILTER (WHERE v IS NULL) AS null_variants,
       count(*) FILTER (WHERE (v ->> 'a')::integer = 3) AS a_is_3
FROM upstream_nested_col_stats;
DROP TABLE upstream_nested_col_stats;
