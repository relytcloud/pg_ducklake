-- Upstream: test/sql/stats/column_stats_update_one_statement.test
-- Skip: the metadata catalog is written through SPI, which leaves no DuckDB QueryLog to count UPDATE statements in.
-- A commit updates the column stats of a table, also for long strings mixed with NULLs.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_col_stats_one_stmt (c0 integer, c1 integer, c2 integer, c3 integer, c4 integer,
  c5 integer, c6 integer, c7 integer, c8 integer, c9 integer, n text, s text) USING ducklake;
INSERT INTO upstream_col_stats_one_stmt
SELECT r, r + 1, r + 2, r + 3, r + 4, r + 5, r + 6, r + 7, r + 8, r + 9, NULL::text,
       CASE WHEN r % 2 = 0 THEN repeat('a', 40) || r END
FROM generate_series(0, 4) AS g(r);
INSERT INTO upstream_col_stats_one_stmt
SELECT r, r + 1, r + 2, r + 3, r + 4, r + 5, r + 6, r + 7, r + 8, r + 9, NULL::text,
       CASE WHEN r % 2 = 0 THEN repeat('0', 40) || r ELSE repeat('z', 40) || r END
FROM generate_series(5, 9) AS g(r);
CALL ducklake.recycle_ddb();
SELECT c.column_name, s.contains_null, s.min_value, s.max_value
FROM ducklake.ducklake_table_column_stats s
JOIN ducklake.ducklake_column c USING (table_id, column_id)
JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_col_stats_one_stmt' AND t.end_snapshot IS NULL
  AND c.column_name IN ('c0', 'c9', 's', 'n') AND c.end_snapshot IS NULL
ORDER BY c.column_name;
SELECT count(*), max(s), count(n) FROM upstream_col_stats_one_stmt WHERE c9 >= 9;
DROP TABLE upstream_col_stats_one_stmt;
