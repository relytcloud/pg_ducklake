-- Upstream: test/sql/issues/issue_1665_interval_null_counts.test
-- NULL tests on INTERVAL columns, which the Parquet writer collects no value or null counts for.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_issue_1665_t (i integer, iv interval) USING ducklake;
INSERT INTO upstream_issue_1665_t VALUES (1, NULL), (2, INTERVAL '5 minutes'), (3, INTERVAL '1 day');
SELECT count(*) FROM upstream_issue_1665_t WHERE iv IS NULL;
SELECT count(*) FROM upstream_issue_1665_t WHERE iv IS NOT NULL;
SELECT count(*) FROM upstream_issue_1665_t WHERE iv IS NOT NULL AND i > 1;
-- The counts are unknown rather than zero.
SELECT s.value_count IS NULL AS value_count_unknown, s.null_count IS NULL AS null_count_unknown
FROM ducklake.ducklake_file_column_stats s
JOIN ducklake.ducklake_table t USING (table_id)
JOIN ducklake.ducklake_column c ON c.table_id = s.table_id AND c.column_id = s.column_id
WHERE t.table_name = 'upstream_issue_1665_t' AND c.column_name = 'iv';
-- Flushed inlined rows.
CREATE TABLE upstream_issue_1665_f (i integer, iv interval) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_issue_1665_f'::regclass);
INSERT INTO upstream_issue_1665_f VALUES (1, NULL), (2, INTERVAL '5 minutes');
SELECT count(*) AS flushed_tables FROM ducklake.flush_inlined_data('upstream_issue_1665_f'::regclass);
SELECT (SELECT count(*) FROM upstream_issue_1665_f WHERE iv IS NULL) AS nulls,
       (SELECT count(*) FROM upstream_issue_1665_f WHERE iv IS NOT NULL) AS not_nulls;
-- File stats do not show a NULL in an INTERVAL column.
CREATE TABLE upstream_issue_1665_n (i integer, iv interval NOT NULL) USING ducklake;
INSERT INTO upstream_issue_1665_n VALUES (1, NULL);
INSERT INTO upstream_issue_1665_n VALUES (1, INTERVAL '1 day');
UPDATE upstream_issue_1665_n SET iv = NULL;
SELECT count(*) FROM upstream_issue_1665_n WHERE iv IS NOT NULL;
-- SET NOT NULL is refused while the column holds NULL values.
ALTER TABLE upstream_issue_1665_t ALTER COLUMN iv SET NOT NULL;
DROP TABLE upstream_issue_1665_t;
DROP TABLE upstream_issue_1665_f;
DROP TABLE upstream_issue_1665_n;
DELETE FROM ducklake.ducklake_metadata WHERE key = 'data_inlining_row_limit' AND scope = 'table';
