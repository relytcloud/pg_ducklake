-- Upstream: test/sql/stats/skip_stats_columns_rewrite.test
-- rewrite_data_files does not reseed the table bounds of a skipped column.
CALL ducklake.set_option('data_inlining_row_limit', 100);
CALL ducklake.set_option('rewrite_delete_threshold', 0);
CREATE TABLE upstream_skip_rewrite_skipped (s text) USING ducklake;
CALL ducklake.set_option('skip_stats_columns', 's', 'upstream_skip_rewrite_skipped'::regclass);

-- The only data file ends up fully deleted, so the inlined rows are the sole remaining source of bounds.
INSERT INTO upstream_skip_rewrite_skipped VALUES ('old');
DELETE FROM upstream_skip_rewrite_skipped;
SELECT count(*) AS flushed FROM ducklake.flush_inlined_data('upstream_skip_rewrite_skipped'::regclass);
INSERT INTO upstream_skip_rewrite_skipped VALUES ('new');
SELECT count(*) AS rewritten FROM ducklake.rewrite_data_files('upstream_skip_rewrite_skipped'::regclass);
SELECT s.min_value, s.max_value FROM ducklake.ducklake_table_column_stats s
JOIN ducklake.ducklake_table t ON t.table_id = s.table_id AND t.end_snapshot IS NULL
WHERE t.table_name = 'upstream_skip_rewrite_skipped';
SELECT min(s), max(s), count(*) FROM upstream_skip_rewrite_skipped;

-- A table without the option recovers exact bounds from the rewrite.
CREATE TABLE upstream_skip_rewrite_kept (s text) USING ducklake;
INSERT INTO upstream_skip_rewrite_kept VALUES (NULL);
DELETE FROM upstream_skip_rewrite_kept;
SELECT count(*) AS flushed FROM ducklake.flush_inlined_data('upstream_skip_rewrite_kept'::regclass);
INSERT INTO upstream_skip_rewrite_kept VALUES ('new');
SELECT count(*) AS rewritten FROM ducklake.rewrite_data_files('upstream_skip_rewrite_kept'::regclass);
SELECT s.min_value, s.max_value FROM ducklake.ducklake_table_column_stats s
JOIN ducklake.ducklake_table t ON t.table_id = s.table_id AND t.end_snapshot IS NULL
WHERE t.table_name = 'upstream_skip_rewrite_kept';

DROP TABLE upstream_skip_rewrite_skipped;
DROP TABLE upstream_skip_rewrite_kept;
DELETE FROM ducklake.ducklake_metadata WHERE key = 'skip_stats_columns' AND scope = 'table';
CALL ducklake.set_option('rewrite_delete_threshold', 0.95);
CALL ducklake.set_option('data_inlining_row_limit', 0);
