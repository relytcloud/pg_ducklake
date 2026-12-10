-- Upstream: test/sql/stats/skip_stats_columns_nested.test
-- Skip: PostgreSQL has no STRUCT or GEOMETRY column types, so an integer[] list stands in for the nested column
-- and the cases that add struct fields are omitted.
-- Skipping a column in skip_stats_columns skips its subtree.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_skip_nested (id integer, l integer[]) USING ducklake;
CALL ducklake.set_option('skip_stats_columns', 'l', 'upstream_skip_nested'::regclass);
INSERT INTO upstream_skip_nested VALUES (1, ARRAY[1, 2]);
SELECT c.column_name, f.min_value IS NULL AS no_min, f.max_value IS NULL AS no_max
FROM ducklake.ducklake_file_column_stats f
JOIN ducklake.ducklake_column c USING (table_id, column_id)
JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_skip_nested' AND t.end_snapshot IS NULL
ORDER BY f.column_id;
SELECT count(*) FROM upstream_skip_nested WHERE l[2] = 2;
-- The option is read live at write time, so a schema change in the same transaction as a write
-- cannot resurrect the bounds from a cached table entry.
BEGIN;
ALTER TABLE upstream_skip_nested ALTER COLUMN id TYPE bigint;
INSERT INTO upstream_skip_nested VALUES (2, ARRAY[3, 4]);
COMMIT;
SELECT count(*) FROM ducklake.ducklake_file_column_stats f
JOIN ducklake.ducklake_column c USING (table_id, column_id)
JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_skip_nested' AND t.end_snapshot IS NULL
  AND c.column_name = 'element' AND f.min_value IS NOT NULL;
DROP TABLE upstream_skip_nested;
