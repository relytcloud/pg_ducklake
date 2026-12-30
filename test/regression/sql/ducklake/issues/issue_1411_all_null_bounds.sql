-- Upstream: test/sql/issues/issue_1411_all_null_bounds.test
-- A column whose first rows are all NULL still gets min/max bounds from later rows.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_issue_1411_t (c real) USING ducklake;
BEGIN;
INSERT INTO upstream_issue_1411_t VALUES (NULL);
INSERT INTO upstream_issue_1411_t VALUES (0.2);
COMMIT;
SELECT s.min_value, s.max_value, s.contains_null
FROM ducklake.ducklake_table_column_stats s JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_issue_1411_t';
SELECT count(*), count(c) FROM upstream_issue_1411_t;
SELECT count(*) FROM upstream_issue_1411_t WHERE c > 10;

-- A float file with a NaN records no bounds although it has values.
CREATE TABLE upstream_issue_1411_n (v double precision) USING ducklake;
BEGIN;
INSERT INTO upstream_issue_1411_n VALUES ('NaN'::double precision);
INSERT INTO upstream_issue_1411_n VALUES (0.2);
COMMIT;
SELECT count(*)
FROM ducklake.ducklake_table_column_stats s JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_issue_1411_n' AND s.min_value IS NULL AND s.max_value IS NULL;
-- A NaN compares above every number, so a pruned file would lose this row.
SELECT count(*) FROM upstream_issue_1411_n WHERE v > 1e300;
SELECT count(*) FILTER (WHERE v = 'NaN'::double precision), count(*) FROM upstream_issue_1411_n;

-- The rows of a column whose stats are skipped are not covered by the bounds of other files.
CREATE TABLE upstream_issue_1411_s (k integer, v integer) USING ducklake;
CALL ducklake.set_option('skip_stats_columns', 'v', 'upstream_issue_1411_s'::regclass);
BEGIN;
INSERT INTO upstream_issue_1411_s VALUES (1, 100);
CALL ducklake.set_option('skip_stats_columns', '', 'upstream_issue_1411_s'::regclass);
INSERT INTO upstream_issue_1411_s VALUES (2, 500);
COMMIT;
SELECT s.min_value, s.max_value
FROM ducklake.ducklake_table_column_stats s JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_issue_1411_s' AND s.column_id = 2;
SELECT count(*) FILTER (WHERE v = 100), count(*) FILTER (WHERE v = 500) FROM upstream_issue_1411_s;
DROP TABLE upstream_issue_1411_t;
DROP TABLE upstream_issue_1411_n;
DROP TABLE upstream_issue_1411_s;
DELETE FROM ducklake.ducklake_metadata WHERE key = 'skip_stats_columns' AND scope = 'table';
