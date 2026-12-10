-- Upstream: test/sql/partitioning/bucket_pruning_reset_retype_set.test
-- HUGEINT targets are omitted: PostgreSQL has no HUGEINT column type.
-- type changes that change the hash of a value, and one that keeps it
CREATE TABLE upstream_bucket_retype_0 (c integer, k integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_bucket_retype_0'::regclass);
CALL ducklake.set_partition('upstream_bucket_retype_0'::regclass, 'bucket(16, c)');
INSERT INTO upstream_bucket_retype_0 VALUES (5, 10), (6, 11);
BEGIN;
CALL ducklake.reset_partition('upstream_bucket_retype_0'::regclass);
ALTER TABLE upstream_bucket_retype_0 ALTER c TYPE double precision;
CALL ducklake.set_partition('upstream_bucket_retype_0'::regclass, 'bucket(16, c)');
INSERT INTO upstream_bucket_retype_0 VALUES (5, 20);
COMMIT;
SELECT k FROM upstream_bucket_retype_0 WHERE c = 5 ORDER BY k;
SELECT k FROM upstream_bucket_retype_0 WHERE c IN (5, 6, 99) ORDER BY k;
INSERT INTO upstream_bucket_retype_0 VALUES (6, 21);
SELECT k FROM upstream_bucket_retype_0 WHERE c = 6 ORDER BY k;
DROP TABLE upstream_bucket_retype_0;
CREATE TABLE upstream_bucket_retype_1 (c integer, k integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_bucket_retype_1'::regclass);
CALL ducklake.set_partition('upstream_bucket_retype_1'::regclass, 'bucket(16, c)');
INSERT INTO upstream_bucket_retype_1 VALUES (5, 10), (6, 11);
BEGIN;
CALL ducklake.reset_partition('upstream_bucket_retype_1'::regclass);
ALTER TABLE upstream_bucket_retype_1 ALTER c TYPE numeric(38,0);
CALL ducklake.set_partition('upstream_bucket_retype_1'::regclass, 'bucket(16, c)');
INSERT INTO upstream_bucket_retype_1 VALUES (5, 20);
COMMIT;
SELECT k FROM upstream_bucket_retype_1 WHERE c = 5 ORDER BY k;
SELECT k FROM upstream_bucket_retype_1 WHERE c IN (5, 6, 99) ORDER BY k;
INSERT INTO upstream_bucket_retype_1 VALUES (6, 21);
SELECT k FROM upstream_bucket_retype_1 WHERE c = 6 ORDER BY k;
DROP TABLE upstream_bucket_retype_1;
CREATE TABLE upstream_bucket_retype_2 (c integer, k integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_bucket_retype_2'::regclass);
CALL ducklake.set_partition('upstream_bucket_retype_2'::regclass, 'bucket(16, c)');
INSERT INTO upstream_bucket_retype_2 VALUES (5, 10), (6, 11);
BEGIN;
CALL ducklake.reset_partition('upstream_bucket_retype_2'::regclass);
ALTER TABLE upstream_bucket_retype_2 ALTER c TYPE bigint;
CALL ducklake.set_partition('upstream_bucket_retype_2'::regclass, 'bucket(16, c)');
INSERT INTO upstream_bucket_retype_2 VALUES (5, 20);
COMMIT;
SELECT k FROM upstream_bucket_retype_2 WHERE c = 5 ORDER BY k;
SELECT k FROM upstream_bucket_retype_2 WHERE c IN (5, 6, 99) ORDER BY k;
INSERT INTO upstream_bucket_retype_2 VALUES (6, 21);
SELECT k FROM upstream_bucket_retype_2 WHERE c = 6 ORDER BY k;
DROP TABLE upstream_bucket_retype_2;
-- a spec that changes nothing is not written again
CREATE TABLE upstream_bucket_retype_same (c integer, k integer) USING ducklake;
CALL ducklake.set_partition('upstream_bucket_retype_same'::regclass, 'bucket(16, c)');
BEGIN;
CALL ducklake.reset_partition('upstream_bucket_retype_same'::regclass);
ALTER TABLE upstream_bucket_retype_same ALTER c TYPE bigint;
CALL ducklake.set_partition('upstream_bucket_retype_same'::regclass, 'bucket(16, c)');
COMMIT;
SELECT count(*) FROM ducklake.ducklake_partition_info
WHERE table_id = (SELECT table_id FROM ducklake.ducklake_table WHERE table_name = 'upstream_bucket_retype_same' AND end_snapshot IS NULL);
DROP TABLE upstream_bucket_retype_same;
