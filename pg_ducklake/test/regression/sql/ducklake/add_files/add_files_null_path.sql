-- Upstream: test/sql/add_files/add_files_null_path.test
-- A file list with a NULL element is rejected and adds no file.
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_null_path
\! mkdir -p /tmp/pg_ducklake_testdata/upstream_add_null_path

CREATE TABLE upstream_add_null_path (i integer) USING ducklake;
SELECT ducklake.raw_query($$ COPY (SELECT 1 AS i) TO '/tmp/pg_ducklake_testdata/upstream_add_null_path/f1.parquet' $$);
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_null_path',
    ['/tmp/pg_ducklake_testdata/upstream_add_null_path/f1.parquet', NULL], schema => 'public') $$);
\set VERBOSITY sqlstate
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_null_path', [NULL], schema => 'public') $$);
SELECT :'LAST_ERROR_MESSAGE' ~ 'Invalid Input Error: File list (cannot contain NULL|must be a string or a list of strings)'
    AS null_list_rejected;
\set VERBOSITY default
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_null_path', NULL, schema => 'public') $$);
SELECT count(*) FROM upstream_add_null_path;
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_null_path',
    ['/tmp/pg_ducklake_testdata/upstream_add_null_path/f1.parquet'], schema => 'public') $$);
SELECT count(*) FROM upstream_add_null_path;

DROP TABLE upstream_add_null_path;
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_null_path
