-- Upstream: test/sql/stats/skip_stats_columns_malformed.test
-- A hand-edited skip_stats_columns value is used for what it can be.
-- PostgreSQL has no STRUCT column type, so plain columns with field ids 1-3 stand in for the struct fields.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_skip_malformed (id integer, x integer, y text) USING ducklake;
CALL ducklake.set_option('skip_stats_columns', 'y', 'upstream_skip_malformed'::regclass);
UPDATE ducklake.ducklake_metadata SET value = '999, notanumber, , 2 ,-1'
WHERE key = 'skip_stats_columns'
  AND scope_id = (SELECT table_id FROM ducklake.ducklake_table
                  WHERE table_name = 'upstream_skip_malformed' AND end_snapshot IS NULL);
-- A table without a row of its own is the only place a global row could apply.
CREATE TABLE upstream_skip_malformed_unset (a integer, b text) USING ducklake;
INSERT INTO ducklake.ducklake_metadata (key, value, scope, scope_id) VALUES ('skip_stats_columns', '1,2', NULL, NULL);
CALL ducklake.recycle_ddb();
-- options() reports the stored value untouched.
SELECT value FROM ducklake.options() WHERE scope_entry = 'public.upstream_skip_malformed';
INSERT INTO upstream_skip_malformed VALUES (1, 1, 'p');
INSERT INTO upstream_skip_malformed_unset VALUES (6, 'unaffected');
-- Id 2 still resolves past the garbage and id 3 does not; the unset table ignored the global row.
SELECT t.table_name, f.column_id, f.min_value IS NULL AS no_min
FROM ducklake.ducklake_file_column_stats f
JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name IN ('upstream_skip_malformed', 'upstream_skip_malformed_unset') AND t.end_snapshot IS NULL
ORDER BY t.table_name, f.column_id;
DELETE FROM ducklake.ducklake_metadata WHERE key = 'skip_stats_columns' AND scope IS NULL;
CALL ducklake.recycle_ddb();
DROP TABLE upstream_skip_malformed;
DROP TABLE upstream_skip_malformed_unset;
