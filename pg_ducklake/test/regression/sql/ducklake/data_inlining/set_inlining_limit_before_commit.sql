-- Upstream: test/sql/data_inlining/set_inlining_limit_before_commit.test
-- Without a catalog-level data_inlining_row_limit the DuckDB session default applies.
DELETE FROM ducklake.ducklake_metadata WHERE key = 'data_inlining_row_limit' AND scope IS NULL;
CALL ducklake.recycle_ddb();
SELECT ducklake.raw_query($$ SET ducklake_default_data_inlining_row_limit = 10 $$);
BEGIN;
CREATE TABLE upstream_limit_commit (i integer) USING ducklake;
CREATE TABLE upstream_limit_commit_empty (i integer) USING ducklake;
INSERT INTO upstream_limit_commit VALUES (42);
SELECT ducklake.raw_query($$ SET ducklake_default_data_inlining_row_limit = 0 $$);
COMMIT;
SELECT * FROM upstream_limit_commit;
SELECT t.table_name, count(d.table_id) AS inlined_tables
FROM ducklake.ducklake_table t LEFT JOIN ducklake.ducklake_inlined_data_tables d USING (table_id)
WHERE t.table_name LIKE 'upstream_limit_commit%' AND t.end_snapshot IS NULL GROUP BY 1 ORDER BY 1;

-- Altered tables need backing storage with the latest columns.
SELECT ducklake.raw_query($$ SET ducklake_default_data_inlining_row_limit = 10 $$);
BEGIN;
ALTER TABLE upstream_limit_commit ADD COLUMN j text DEFAULT 'old';
INSERT INTO upstream_limit_commit VALUES (43, 'new');
SELECT ducklake.raw_query($$ SET ducklake_default_data_inlining_row_limit = 0 $$);
COMMIT;
SELECT * FROM upstream_limit_commit ORDER BY i;
SELECT t.table_name, count(d.table_id) AS inlined_tables
FROM ducklake.ducklake_table t LEFT JOIN ducklake.ducklake_inlined_data_tables d USING (table_id)
WHERE t.table_name LIKE 'upstream_limit_commit%' AND t.end_snapshot IS NULL GROUP BY 1 ORDER BY 1;
SELECT count(*) AS data_files FROM ducklake.list_files('upstream_limit_commit'::regclass);
SELECT ducklake.raw_query($$ RESET ducklake_default_data_inlining_row_limit $$);
DROP TABLE upstream_limit_commit, upstream_limit_commit_empty;
CALL ducklake.set_option('data_inlining_row_limit', 0);
