-- Upstream: test/sql/transaction/drop_column_local_inlined_data.test
-- Dropping columns of a table with rows inlined in the same transaction.
-- PostgreSQL has no STRUCT column type, so the nested column is a list.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_drop_column_inlined (a integer, b text, s integer[]) USING ducklake;
BEGIN;
INSERT INTO upstream_drop_column_inlined VALUES (1, 'one', ARRAY[10, 100]), (2, 'two', ARRAY[20, 200]);
ALTER TABLE upstream_drop_column_inlined DROP COLUMN s;
ALTER TABLE upstream_drop_column_inlined DROP COLUMN a;
SELECT b FROM upstream_drop_column_inlined ORDER BY b;
INSERT INTO upstream_drop_column_inlined VALUES ('three');
COMMIT;
SELECT b FROM upstream_drop_column_inlined ORDER BY b;
SELECT count(*) AS data_files FROM ducklake.list_files('upstream_drop_column_inlined'::regclass);

-- the statistics of the dropped columns are not committed
SELECT c.column_name, s.min_value, s.max_value
FROM ducklake.ducklake_table_column_stats s
JOIN ducklake.ducklake_column c ON c.table_id = s.table_id AND c.column_id = s.column_id
JOIN ducklake.ducklake_table t ON t.table_id = s.table_id
WHERE t.table_name = 'upstream_drop_column_inlined' AND t.end_snapshot IS NULL
ORDER BY 1, 2, 3;

DROP TABLE upstream_drop_column_inlined;
CALL ducklake.set_option('data_inlining_row_limit', 0);
