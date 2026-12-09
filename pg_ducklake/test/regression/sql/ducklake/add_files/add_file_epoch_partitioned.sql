-- Upstream: test/sql/add_files/add_file_epoch_partitioned.test
-- ducklake_add_data_files on a table partitioned by epoch transforms.
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_file_epoch
\! mkdir -p /tmp/pg_ducklake_testdata/upstream_add_file_epoch/full/epoch_month=649/epoch_day=19763
\! mkdir -p /tmp/pg_ducklake_testdata/upstream_add_file_epoch/reorder/epoch_day=19763/epoch_month=649
\! mkdir -p /tmp/pg_ducklake_testdata/upstream_add_file_epoch/subset/epoch_month=649
SET datestyle TO ISO;
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_add_file_epoch (id integer, v text, dt date) USING ducklake;
CALL ducklake.set_partition('upstream_add_file_epoch'::regclass, 'epoch_month(dt)', 'epoch_day(dt)');
INSERT INTO upstream_add_file_epoch VALUES (1, 'a', '2024-01-15'), (2, 'b', '2024-02-10'), (3, 'c', '2024-04-20');
-- 2024-02-10 = month ordinal 649, day ordinal 19763
SELECT ducklake.raw_query($$
  COPY (SELECT 10 AS id, 'x' AS v, DATE '2024-02-10' AS dt)
  TO '/tmp/pg_ducklake_testdata/upstream_add_file_epoch/full/epoch_month=649/epoch_day=19763/full_match.parquet' (FORMAT parquet) $$);
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_file_epoch',
    '/tmp/pg_ducklake_testdata/upstream_add_file_epoch/full/epoch_month=649/epoch_day=19763/full_match.parquet', schema => 'public') $$);
SELECT pv.partition_key_index, pv.partition_value
FROM ducklake.ducklake_file_partition_value pv JOIN ducklake.ducklake_data_file f USING (data_file_id)
WHERE f.end_snapshot IS NULL AND f.path LIKE '%upstream_add_file_epoch/%full_match.parquet' ORDER BY 1;
SELECT * FROM upstream_add_file_epoch WHERE id = 10;
SELECT count(*) FROM upstream_add_file_epoch WHERE dt = DATE '2024-02-10';
-- the added file participates in stats-based filtering on the source column
SELECT count(*) FROM upstream_add_file_epoch WHERE dt >= DATE '2024-02-01';
-- partition keys in a different directory order are accepted
SELECT ducklake.raw_query($$
  COPY (SELECT 11 AS id, 'y' AS v, DATE '2024-02-10' AS dt)
  TO '/tmp/pg_ducklake_testdata/upstream_add_file_epoch/reorder/epoch_day=19763/epoch_month=649/reorder.parquet' (FORMAT parquet) $$);
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_file_epoch',
    '/tmp/pg_ducklake_testdata/upstream_add_file_epoch/reorder/epoch_day=19763/epoch_month=649/reorder.parquet', schema => 'public') $$);
SELECT pv.partition_key_index, pv.partition_value
FROM ducklake.ducklake_file_partition_value pv JOIN ducklake.ducklake_data_file f USING (data_file_id)
WHERE f.end_snapshot IS NULL AND f.path LIKE '%upstream_add_file_epoch/%reorder.parquet' ORDER BY 1;
SELECT count(*) FROM upstream_add_file_epoch WHERE dt = DATE '2024-02-10';
-- a file missing one of the partition keys is rejected
SELECT ducklake.raw_query($$
  COPY (SELECT 12 AS id, 'z' AS v, DATE '2024-02-15' AS dt)
  TO '/tmp/pg_ducklake_testdata/upstream_add_file_epoch/subset/epoch_month=649/subset.parquet' (FORMAT parquet) $$);
\set VERBOSITY sqlstate
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_file_epoch',
    '/tmp/pg_ducklake_testdata/upstream_add_file_epoch/subset/epoch_month=649/subset.parquet', schema => 'public') $$);
SELECT :'LAST_ERROR_MESSAGE' LIKE '%contains an invalid partition value for the table configuration%' AS rejected;
\set VERBOSITY default
SELECT count(*) FROM upstream_add_file_epoch;
DROP TABLE upstream_add_file_epoch;
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_file_epoch
