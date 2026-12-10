-- Upstream: test/sql/partitioning/bucket_long_values.test
-- HUGEINT has no PostgreSQL column type; numeric(38,0) is stored as DECIMAL and hashes differently, so only the string buckets are checked.
CREATE TABLE upstream_bucket_long_s (id integer, c text) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_bucket_long_s'::regclass);
CALL ducklake.set_partition('upstream_bucket_long_s'::regclass, 'bucket(7, c)');
INSERT INTO upstream_bucket_long_s SELECT g, repeat('x', 13 + g) FROM generate_series(0, 4) AS g;
-- the buckets of the Iceberg Murmur3 hash, 13 to 17 times 'x' fall into 1, 2, 3, 3 and 6
SELECT pv.partition_value, sum(df.record_count) AS records
FROM ducklake.ducklake_file_partition_value pv
JOIN ducklake.ducklake_data_file df USING (data_file_id)
JOIN ducklake.ducklake_table t ON t.table_id = df.table_id
WHERE t.table_name = 'upstream_bucket_long_s'
GROUP BY 1 ORDER BY 1;
SELECT count(*) FROM upstream_bucket_long_s WHERE c = repeat('x', 16);
DROP TABLE upstream_bucket_long_s;
