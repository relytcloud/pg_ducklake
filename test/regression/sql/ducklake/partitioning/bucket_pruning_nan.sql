-- Upstream: test/sql/partitioning/bucket_pruning_nan.test
-- STRUCT and MAP bucket columns have no PostgreSQL spelling; files-read counts are not exposed.
-- every NaN compares equal, but a NaN with the sign bit set has another bucket
CREATE TABLE upstream_bucket_nan_d (d double precision, k integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_bucket_nan_d'::regclass);
CALL ducklake.set_partition('upstream_bucket_nan_d'::regclass, 'bucket(8, d)');
INSERT INTO upstream_bucket_nan_d VALUES ('nan'::double precision, 1);
INSERT INTO upstream_bucket_nan_d SELECT -('nan'::double precision), 2;
SELECT count(DISTINCT pv.partition_value) AS nan_buckets
FROM ducklake.ducklake_file_partition_value pv
JOIN ducklake.ducklake_data_file df USING (data_file_id)
JOIN ducklake.ducklake_table t ON t.table_id = df.table_id
WHERE t.table_name = 'upstream_bucket_nan_d';
SELECT k FROM upstream_bucket_nan_d WHERE d = 'nan'::double precision ORDER BY k;
SELECT k FROM upstream_bucket_nan_d WHERE d IN ('nan'::double precision, 1.5, 2.5) ORDER BY k;
SELECT k FROM upstream_bucket_nan_d WHERE d IN (1.5, 'nan'::double precision) AND d <> 7.5 ORDER BY k;
SELECT k FROM upstream_bucket_nan_d WHERE d = -('nan'::double precision) ORDER BY k;
INSERT INTO upstream_bucket_nan_d VALUES (1.5, 3);
SELECT k FROM upstream_bucket_nan_d WHERE d = 1.5;
SELECT k FROM upstream_bucket_nan_d WHERE d IN ('nan'::double precision, 1.5, 2.5) ORDER BY k;

CREATE TABLE upstream_bucket_nan_f (d real, k integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_bucket_nan_f'::regclass);
CALL ducklake.set_partition('upstream_bucket_nan_f'::regclass, 'bucket(8, d)');
INSERT INTO upstream_bucket_nan_f VALUES ('nan'::real, 1);
INSERT INTO upstream_bucket_nan_f SELECT -('nan'::real), 2;
SELECT k FROM upstream_bucket_nan_f WHERE d = 'nan'::real ORDER BY k;
SELECT k FROM upstream_bucket_nan_f WHERE d IN ('nan'::real, 1.5, 2.5) ORDER BY k;
SELECT k FROM upstream_bucket_nan_f WHERE d IN (1.5, 'nan'::real) AND d <> 7.5 ORDER BY k;
SELECT k FROM upstream_bucket_nan_f WHERE d = -('nan'::real) ORDER BY k;

-- nested values hash their text, which keeps the sign of a NaN and of a zero
CREATE TABLE upstream_bucket_nan_l (d double precision[], k integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_bucket_nan_l'::regclass);
CALL ducklake.set_partition('upstream_bucket_nan_l'::regclass, 'bucket(8, d)');
INSERT INTO upstream_bucket_nan_l SELECT ARRAY[-('nan'::double precision)], 1;
INSERT INTO upstream_bucket_nan_l SELECT ARRAY[-(0.0::double precision)], 2;
SELECT k FROM upstream_bucket_nan_l WHERE d = ARRAY['nan'::double precision];
SELECT k FROM upstream_bucket_nan_l WHERE d = ARRAY[0.0::double precision];

-- other constants and a top-level zero still find their rows
CREATE TABLE upstream_bucket_nan_p (d double precision, k integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_bucket_nan_p'::regclass);
CALL ducklake.set_partition('upstream_bucket_nan_p'::regclass, 'bucket(16, d)');
INSERT INTO upstream_bucket_nan_p SELECT g - 32, g FROM generate_series(0, 63) AS g;
SELECT k FROM upstream_bucket_nan_p WHERE d = 0;
SELECT k FROM upstream_bucket_nan_p WHERE d = -(0.0::double precision);
SELECT k FROM upstream_bucket_nan_p WHERE d IN (0, NULL);
CREATE TABLE upstream_bucket_nan_q (l double precision[], k integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_bucket_nan_q'::regclass);
CALL ducklake.set_partition('upstream_bucket_nan_q'::regclass, 'bucket(16, l)');
INSERT INTO upstream_bucket_nan_q SELECT ARRAY[g + 0.5::double precision], g FROM generate_series(0, 63) AS g;
SELECT k FROM upstream_bucket_nan_q WHERE l = ARRAY[5.5::double precision];
DROP TABLE upstream_bucket_nan_d, upstream_bucket_nan_f, upstream_bucket_nan_l, upstream_bucket_nan_p, upstream_bucket_nan_q;
