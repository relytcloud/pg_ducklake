-- Upstream: test/sql/stats/rewrite_stats_file_without_column_stats.test
-- Rewriting deletes recomputes the table stats when another file has no column stats.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_rewrite_no_col_stats (i integer) USING ducklake;
CALL ducklake.set_option('rewrite_delete_threshold', 0.5, 'upstream_rewrite_no_col_stats'::regclass);
INSERT INTO upstream_rewrite_no_col_stats SELECT i FROM generate_series(0, 9) AS g(i);
INSERT INTO upstream_rewrite_no_col_stats SELECT i FROM generate_series(10, 19) AS g(i);
DELETE FROM upstream_rewrite_no_col_stats WHERE i < 8;
-- The second file, which the rewrite does not touch, loses its column stats.
DELETE FROM ducklake.ducklake_file_column_stats
WHERE data_file_id = (SELECT max(f.data_file_id) FROM ducklake.ducklake_data_file f
                      JOIN ducklake.ducklake_table t USING (table_id)
                      WHERE t.table_name = 'upstream_rewrite_no_col_stats' AND t.end_snapshot IS NULL);
SELECT * FROM ducklake.rewrite_data_files('upstream_rewrite_no_col_stats'::regclass);
SELECT count(*), min(i), max(i) FROM upstream_rewrite_no_col_stats;
DROP TABLE upstream_rewrite_no_col_stats;
