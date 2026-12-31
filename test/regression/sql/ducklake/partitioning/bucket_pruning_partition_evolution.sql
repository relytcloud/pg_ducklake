-- Upstream: test/sql/partitioning/bucket_pruning_partition_evolution.test
-- unpartitioned file, bucket spec set inside a transaction
CREATE TABLE upstream_bucket_evo_t (id integer, payload text) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_bucket_evo_t'::regclass);
INSERT INTO upstream_bucket_evo_t VALUES (42, 'forty_two');
BEGIN;
CALL ducklake.set_partition('upstream_bucket_evo_t'::regclass, 'bucket(4, id)');
SELECT id, payload FROM upstream_bucket_evo_t WHERE id = 42;
INSERT INTO upstream_bucket_evo_t VALUES (43, 'forty_three');
SELECT id, payload FROM upstream_bucket_evo_t WHERE id IN (42, 43) ORDER BY id;
ROLLBACK;
-- unpartitioned file, bucket spec committed
CALL ducklake.set_partition('upstream_bucket_evo_t'::regclass, 'bucket(4, id)');
SELECT id, payload FROM upstream_bucket_evo_t WHERE id = 42;
-- files from both specs are returned
INSERT INTO upstream_bucket_evo_t VALUES (43, 'forty_three');
SELECT id, payload FROM upstream_bucket_evo_t WHERE id IN (42, 43) ORDER BY id;
-- bucket count changed: old bucket values are not comparable with the new spec
CREATE TABLE upstream_bucket_evo_u (id integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_bucket_evo_u'::regclass);
CALL ducklake.set_partition('upstream_bucket_evo_u'::regclass, 'bucket(8, id)');
INSERT INTO upstream_bucket_evo_u SELECT g FROM generate_series(0, 19) AS g;
CALL ducklake.set_partition('upstream_bucket_evo_u'::regclass, 'bucket(3, id)');
INSERT INTO upstream_bucket_evo_u SELECT g FROM generate_series(0, 19) AS g;
SELECT id FROM upstream_bucket_evo_u WHERE id = 0;
SELECT id FROM upstream_bucket_evo_u WHERE id = 7;
SELECT id FROM upstream_bucket_evo_u WHERE id = 19;
DROP TABLE upstream_bucket_evo_t, upstream_bucket_evo_u;
