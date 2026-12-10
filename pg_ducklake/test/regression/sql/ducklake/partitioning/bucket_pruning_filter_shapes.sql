-- Upstream: test/sql/partitioning/bucket_pruning_filter_shapes.test
-- Files-read counts are not exposed through PostgreSQL EXPLAIN; the results of every filter shape are checked.
CREATE TABLE upstream_bucket_shapes_t (i integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_bucket_shapes_t'::regclass);
CALL ducklake.set_partition('upstream_bucket_shapes_t'::regclass, 'bucket(10, i)');
INSERT INTO upstream_bucket_shapes_t SELECT g FROM generate_series(0, 99) AS g;
-- 0 and 1 share a bucket, 5 has another one
SELECT x, (ducklake.murmur3_32(x) & 2147483647) % 10 AS bucket FROM (VALUES (0), (1), (5)) vals(x) ORDER BY x;
SELECT count(DISTINCT pv.partition_value) AS buckets
FROM ducklake.ducklake_file_partition_value pv
JOIN ducklake.ducklake_data_file df USING (data_file_id)
JOIN ducklake.ducklake_table t ON t.table_id = df.table_id
WHERE t.table_name = 'upstream_bucket_shapes_t';
SELECT i FROM upstream_bucket_shapes_t WHERE i IN (0, 1, 5) ORDER BY i;
-- a NULL in the list matches no row, so it adds no bucket
SELECT i FROM upstream_bucket_shapes_t WHERE i IN (1, 5, NULL) ORDER BY i;
-- a disjunction is not folded through the bucket transform
SELECT i FROM upstream_bucket_shapes_t WHERE i = 1 OR i = 5 ORDER BY i;
-- neither is an IN list over an expression of the column
SELECT i FROM upstream_bucket_shapes_t WHERE CAST(i AS text) IN ('1', '5', '9') ORDER BY i;
-- nor a filter shape that is no comparison at all
SELECT i FROM upstream_bucket_shapes_t WHERE CASE WHEN i > 5 THEN i < 8 ELSE false END ORDER BY i;
CREATE TABLE upstream_bucket_shapes_s (v text) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_bucket_shapes_s'::regclass);
CALL ducklake.set_partition('upstream_bucket_shapes_s'::regclass, 'bucket(4, v)');
INSERT INTO upstream_bucket_shapes_s SELECT 'v' || g FROM generate_series(0, 19) AS g;
-- the element that is not a constant never matches here, so only the rows of the constants are returned
SELECT v FROM upstream_bucket_shapes_s WHERE v IN ('v1', 'v5', v || 'x') ORDER BY v;
SELECT count(*) FROM upstream_bucket_shapes_s WHERE v IN ('v1', 'v5', v);
SELECT count(*) FROM upstream_bucket_shapes_t WHERE i IN (1, 5, i);
DROP TABLE upstream_bucket_shapes_t, upstream_bucket_shapes_s;
