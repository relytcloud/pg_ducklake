-- Upstream: test/sql/add_files/add_files_hive_key_missing_from_path.test
-- A column read from the hive path of an added file fails cleanly when the stored path lost the key.
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_hive_missing_hive /tmp/pg_ducklake_testdata/upstream_add_hive_missing_moved

CREATE TABLE upstream_add_hive_missing (part integer, val integer) USING ducklake;
SELECT ducklake.raw_query($$
  COPY (SELECT 7 AS part, 42 AS val) TO '/tmp/pg_ducklake_testdata/upstream_add_hive_missing_hive' (FORMAT 'parquet', PARTITION_BY (part)) $$);
-- a byte-identical file under a directory that does not name the partition key
SELECT ducklake.raw_query($$
  COPY (SELECT 7 AS other, 42 AS val) TO '/tmp/pg_ducklake_testdata/upstream_add_hive_missing_moved' (FORMAT 'parquet', PARTITION_BY (other)) $$);
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_hive_missing',
    '/tmp/pg_ducklake_testdata/upstream_add_hive_missing_hive/part=7/*.parquet', schema => 'public', hive_partitioning => true) $$);
SELECT part, val FROM upstream_add_hive_missing;
UPDATE ducklake.ducklake_data_file SET path = replace(path, '_hive/part=7', '_moved/other=7')
WHERE path LIKE '%upstream_add_hive_missing_hive/part=7%';
CALL ducklake.recycle_ddb();
\set VERBOSITY sqlstate
SELECT part, val FROM upstream_add_hive_missing;
SELECT :'LAST_ERROR_MESSAGE' LIKE '%should have been read from hive partitions%' AS fails_cleanly;
\set VERBOSITY default

DROP TABLE upstream_add_hive_missing;
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_hive_missing_hive /tmp/pg_ducklake_testdata/upstream_add_hive_missing_moved
