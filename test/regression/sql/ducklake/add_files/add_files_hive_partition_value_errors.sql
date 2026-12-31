-- Upstream: test/sql/add_files/add_files_hive_partition_value_errors.test
-- Skip: the nested-column hive partition case needs a STRUCT column, which has no PostgreSQL DDL.
-- A negative bucket is not a hive partition value that can be added.
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_hive_value_errors

-- bucket numbers are never negative, and 3 is the bucket of i = 3
CREATE TABLE upstream_add_hive_value_errors (i integer) USING ducklake;
CALL ducklake.set_partition('upstream_add_hive_value_errors'::regclass, 'bucket(4, i)');
SELECT ducklake.raw_query($$
  COPY (SELECT 1 AS i, -1 AS bucket UNION ALL SELECT 3, 3)
  TO '/tmp/pg_ducklake_testdata/upstream_add_hive_value_errors' (FORMAT parquet, PARTITION_BY (bucket)) $$);
\set VERBOSITY sqlstate
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_hive_value_errors',
    '/tmp/pg_ducklake_testdata/upstream_add_hive_value_errors/bucket=-1/*.parquet', schema => 'public', hive_partitioning => true) $$);
SELECT :'LAST_ERROR_MESSAGE' LIKE '%contains an invalid partition value for the table configuration%' AS negative_bucket_rejected;
\set VERBOSITY default
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_hive_value_errors',
    '/tmp/pg_ducklake_testdata/upstream_add_hive_value_errors/bucket=3/*.parquet', schema => 'public', hive_partitioning => true) $$);
SELECT i FROM upstream_add_hive_value_errors WHERE i = 3;
SELECT count(*) FROM upstream_add_hive_value_errors;

DROP TABLE upstream_add_hive_value_errors;
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_hive_value_errors
