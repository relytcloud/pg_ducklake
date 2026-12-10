-- Test ducklake.set_option('data_inlining_row_limit', ...)
-- This option controls the row limit for data inlining in DuckLake.
-- Inserts with fewer rows than the limit are stored inline in the metadata catalog
-- instead of creating Parquet files.

-- Ensure inlining is disabled at the start (may be non-zero from upstream default)
CALL ducklake.set_option('data_inlining_row_limit', 0);

-- Test 1: Create a table with inlining disabled and insert data
CREATE TABLE test_no_inlining (i INT, j VARCHAR) USING ducklake;
INSERT INTO test_no_inlining VALUES (1, 'one'), (2, 'two');

-- Verify data is readable
SELECT * FROM test_no_inlining ORDER BY i;

-- Check inlined data table metadata entry exists (DuckDB always creates one)
SELECT COUNT(*) AS inlined_table_count
FROM ducklake.ducklake_inlined_data_tables
WHERE table_id = (SELECT table_id FROM ducklake.ducklake_table WHERE table_name = 'test_no_inlining');

DROP TABLE test_no_inlining;

-- Test 3: Enable data inlining and create a table
CALL ducklake.set_option('data_inlining_row_limit', 100);

CREATE TABLE test_inlining (i INT, j VARCHAR) USING ducklake;
INSERT INTO test_inlining VALUES (1, 'one'), (2, 'two');

-- Verify data is readable
SELECT * FROM test_inlining ORDER BY i;

-- Check that inlined data table exists for this table
SELECT COUNT(*) AS inlined_table_count
FROM ducklake.ducklake_inlined_data_tables
WHERE table_id = (SELECT table_id FROM ducklake.ducklake_table WHERE table_name = 'test_inlining');

-- Get the inlined table name
SELECT table_name AS inlined_table_name
FROM ducklake.ducklake_inlined_data_tables
WHERE table_id = (SELECT table_id FROM ducklake.ducklake_table WHERE table_name = 'test_inlining')
\gset

-- Query the inlined data table content directly using the dynamic table name
-- The inlined data table stores _ducklake_row_id, _ducklake_begin_snapshot, _ducklake_end_snapshot, then user columns
SELECT _ducklake_row_id, i, convert_from(j, 'UTF8') AS j FROM ducklake.:inlined_table_name ORDER BY _ducklake_row_id;

-- Test 4: Insert more data within inlining limit - should still be inlined
INSERT INTO test_inlining VALUES (3, 'three'), (4, 'four');
SELECT * FROM test_inlining ORDER BY i;

-- Verify inlined data table now has more rows
SELECT COUNT(*) AS total_inlined_rows FROM ducklake.:inlined_table_name;

-- Test 5: Disable inlining and insert more data
CALL ducklake.set_option('data_inlining_row_limit', 0);

INSERT INTO test_inlining VALUES (5, 'five'), (6, 'six');
SELECT * FROM test_inlining ORDER BY i;

-- Inlined table should still have same row count (new data goes to parquet)
SELECT COUNT(*) AS inlined_rows_after_disable FROM ducklake.:inlined_table_name;

-- Test 6: flush inlined data for one table
SELECT * FROM ducklake.flush_inlined_data('test_inlining'::regclass);
SELECT COUNT(*) AS row_count_after_flush FROM test_inlining;

-- Cleanup
DROP TABLE test_inlining;
