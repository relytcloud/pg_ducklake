-- Upstream: test/sql/issues/issue_1295_add_files_not_null.test
-- ducklake_add_data_files refuses a file with NULL values in a NOT NULL column.
CALL ducklake.set_option('data_inlining_row_limit', 0);
SELECT ducklake.raw_query($$
    COPY (SELECT * FROM (VALUES (1, 10), (2, NULL)) v(id, x))
    TO '/tmp/pg_ducklake_testdata/upstream_issue_1295_nulls.parquet' (FORMAT parquet)
$$);
SELECT ducklake.raw_query($$
    COPY (SELECT * FROM (VALUES (3, 30), (4, 40)) v(id, x))
    TO '/tmp/pg_ducklake_testdata/upstream_issue_1295_values.parquet' (FORMAT parquet)
$$);
SELECT ducklake.raw_query($$
    COPY (SELECT 5 AS id) TO '/tmp/pg_ducklake_testdata/upstream_issue_1295_missing.parquet' (FORMAT parquet)
$$);
CREATE TABLE upstream_issue_1295_t (id integer, x integer NOT NULL) USING ducklake;
SELECT ducklake.raw_query($$
    CALL ducklake_add_data_files('pgducklake', 'upstream_issue_1295_t',
        '/tmp/pg_ducklake_testdata/upstream_issue_1295_nulls.parquet', schema => 'public')
$$);
SELECT count(*) FROM upstream_issue_1295_t;
-- A file without NULL values is registered.
SELECT ducklake.raw_query($$
    CALL ducklake_add_data_files('pgducklake', 'upstream_issue_1295_t',
        '/tmp/pg_ducklake_testdata/upstream_issue_1295_values.parquet', schema => 'public')
$$);
SELECT count(*), count(x) FROM upstream_issue_1295_t;
-- A file that does not have the column at all reads NULL for it.
SELECT ducklake.raw_query($$
    CALL ducklake_add_data_files('pgducklake', 'upstream_issue_1295_t',
        '/tmp/pg_ducklake_testdata/upstream_issue_1295_missing.parquet', schema => 'public', allow_missing => true)
$$);
SELECT count(*), count(x) FROM upstream_issue_1295_t;
-- The same file goes into a table that allows NULL values.
CREATE TABLE upstream_issue_1295_n (id integer, x integer) USING ducklake;
SELECT ducklake.raw_query($$
    CALL ducklake_add_data_files('pgducklake', 'upstream_issue_1295_n',
        '/tmp/pg_ducklake_testdata/upstream_issue_1295_nulls.parquet', schema => 'public')
$$);
SELECT count(*), count(x) FROM upstream_issue_1295_n;
-- An insert refuses the same rows with the same error.
INSERT INTO upstream_issue_1295_t VALUES (6, NULL);
-- A NULL in one row group of a file is found whichever row group it is in.
SELECT ducklake.raw_query($$
    COPY (SELECT 1 AS id, NULL::INTEGER AS x UNION ALL SELECT 2, 20)
    TO '/tmp/pg_ducklake_testdata/upstream_issue_1295_rg1.parquet' (FORMAT parquet, ROW_GROUP_SIZE 1)
$$);
SELECT ducklake.raw_query($$
    COPY (SELECT 1 AS id, 10 AS x UNION ALL SELECT 2, NULL::INTEGER)
    TO '/tmp/pg_ducklake_testdata/upstream_issue_1295_rg2.parquet' (FORMAT parquet, ROW_GROUP_SIZE 1)
$$);
SELECT ducklake.raw_query($$
    CALL ducklake_add_data_files('pgducklake', 'upstream_issue_1295_t',
        '/tmp/pg_ducklake_testdata/upstream_issue_1295_rg1.parquet', schema => 'public')
$$);
SELECT ducklake.raw_query($$
    CALL ducklake_add_data_files('pgducklake', 'upstream_issue_1295_t',
        '/tmp/pg_ducklake_testdata/upstream_issue_1295_rg2.parquet', schema => 'public')
$$);
SELECT count(*), count(x) FROM upstream_issue_1295_t;
DROP TABLE upstream_issue_1295_t;
DROP TABLE upstream_issue_1295_n;
