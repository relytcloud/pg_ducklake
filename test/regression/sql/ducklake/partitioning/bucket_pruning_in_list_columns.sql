-- Upstream: test/sql/partitioning/bucket_pruning_in_list_columns.test
CREATE TABLE upstream_bucket_inlist_s (v text) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_bucket_inlist_s'::regclass);
CALL ducklake.set_partition('upstream_bucket_inlist_s'::regclass, 'bucket(4, v)');
INSERT INTO upstream_bucket_inlist_s SELECT 'v' || g FROM generate_series(0, 19) AS g;
CREATE TABLE upstream_bucket_inlist_t (i integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_bucket_inlist_t'::regclass);
CALL ducklake.set_partition('upstream_bucket_inlist_t'::regclass, 'bucket(10, i)');
INSERT INTO upstream_bucket_inlist_t SELECT g FROM generate_series(0, 99) AS g;
SELECT count(*) FROM upstream_bucket_inlist_s WHERE v IN ('v1', 'v5', v);
SELECT count(*) FROM upstream_bucket_inlist_s WHERE v IN ('v1', 'v5', lower(v));
SELECT count(*) FROM upstream_bucket_inlist_s WHERE v IN ('v1', v) AND v <> 'zz';
SELECT count(*) FROM upstream_bucket_inlist_t WHERE i IN (1, 5, i);
SELECT count(*) FROM upstream_bucket_inlist_t WHERE i IN (1, 5, i / 1);
-- lists of constants still return their rows, and a NULL in the list matches no row
SELECT count(*) FROM upstream_bucket_inlist_s WHERE v IN ('v1', 'v5', NULL);
SELECT count(*) FROM upstream_bucket_inlist_s WHERE v IN ('v1', 'v5');
DROP TABLE upstream_bucket_inlist_s, upstream_bucket_inlist_t;
