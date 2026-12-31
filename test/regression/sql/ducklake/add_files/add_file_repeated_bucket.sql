-- Upstream: test/sql/add_files/add_file_repeated_bucket.test
-- Added files map repeated bucket transforms to the correct partition_key_index.
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_repeated_bucket

CREATE TABLE upstream_add_repeated_bucket (id integer, c integer) USING ducklake;
CALL ducklake.set_partition('upstream_add_repeated_bucket'::regclass, 'id', 'bucket(4, c)', 'bucket(8, c)', 'bucket(16, c)');
SELECT ducklake.raw_query($$
  COPY (SELECT 10 AS id, 42 AS c, 1 AS bucket, 5 AS bucket_c, 13 AS bucket_c_2)
  TO '/tmp/pg_ducklake_testdata/upstream_add_repeated_bucket' (FORMAT parquet, PARTITION_BY (id, bucket, bucket_c, bucket_c_2))
$$);
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_repeated_bucket',
    '/tmp/pg_ducklake_testdata/upstream_add_repeated_bucket/id=10/bucket=1/bucket_c=5/bucket_c_2=13/*.parquet', schema => 'public')
$$);
SELECT v.partition_key_index, v.partition_value
FROM ducklake.ducklake_file_partition_value v JOIN ducklake.ducklake_data_file f USING (data_file_id)
WHERE f.path LIKE '%bucket_c_2=13%'
  AND f.table_id = (SELECT table_id FROM ducklake.ducklake_table
                    WHERE table_name = 'upstream_add_repeated_bucket' AND end_snapshot IS NULL)
ORDER BY v.partition_key_index;
SELECT * FROM upstream_add_repeated_bucket;

DROP TABLE upstream_add_repeated_bucket;
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_repeated_bucket
