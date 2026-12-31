-- Upstream: test/sql/issues/inlined_reader_empty_read.test
-- An errored inlined-data read raises a catchable error and leaves the session usable.
CREATE TABLE upstream_inlined_empty_read (i integer, v text) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_inlined_empty_read'::regclass);
INSERT INTO upstream_inlined_empty_read VALUES (1, 'hello'), (2, 'world');
SELECT i, v FROM upstream_inlined_empty_read ORDER BY i;
-- Force an errored inlined read by dropping the backing inlined-data table.
SELECT format('DROP TABLE ducklake.%I', i.table_name) AS drop_inlined
FROM ducklake.ducklake_inlined_data_tables i JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_inlined_empty_read' \gset
:drop_inlined;
\set VERBOSITY sqlstate
SELECT i, v FROM upstream_inlined_empty_read ORDER BY i;
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Failed to read inlined data from DuckLake%' AS expected_error;
SELECT 1 AS still_usable;
-- Unregister the dropped inlined table so later maintenance does not look for it.
DELETE FROM ducklake.ducklake_inlined_data_tables i USING ducklake.ducklake_table t
WHERE i.table_id = t.table_id AND t.table_name = 'upstream_inlined_empty_read';
CALL ducklake.recycle_ddb();
DROP TABLE upstream_inlined_empty_read;
DELETE FROM ducklake.ducklake_metadata WHERE key = 'data_inlining_row_limit' AND scope = 'table';
