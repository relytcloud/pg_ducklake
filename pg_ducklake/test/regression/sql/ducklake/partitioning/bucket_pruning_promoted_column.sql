-- Upstream: test/sql/partitioning/bucket_pruning_promoted_column.test
-- The HUGEINT promotion is omitted: PostgreSQL has no HUGEINT column type.
-- INTEGER and BIGINT values hash alike, so the old bucket values still match
CREATE TABLE upstream_bucket_promoted_b (c integer, k integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_bucket_promoted_b'::regclass);
CALL ducklake.set_partition('upstream_bucket_promoted_b'::regclass, 'bucket(16, c)');
INSERT INTO upstream_bucket_promoted_b VALUES (5, 1), (6, 2);
ALTER TABLE upstream_bucket_promoted_b ALTER c TYPE bigint;
SELECT k FROM upstream_bucket_promoted_b WHERE c = 5;
SELECT k FROM upstream_bucket_promoted_b WHERE c IN (5, 6, 99) ORDER BY k;
CREATE TABLE upstream_bucket_promoted_d (c date, k integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_bucket_promoted_d'::regclass);
CALL ducklake.set_partition('upstream_bucket_promoted_d'::regclass, 'bucket(16, c)');
INSERT INTO upstream_bucket_promoted_d VALUES (DATE '2020-01-05', 1);
ALTER TABLE upstream_bucket_promoted_d ALTER c TYPE timestamp;
-- without the filter every row is still there
SELECT c, k FROM upstream_bucket_promoted_d;
SELECT k FROM upstream_bucket_promoted_d WHERE c = TIMESTAMP '2020-01-05 00:00:00';
DROP TABLE upstream_bucket_promoted_b, upstream_bucket_promoted_d;
