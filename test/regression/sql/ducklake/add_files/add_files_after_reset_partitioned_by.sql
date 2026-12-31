-- Upstream: test/sql/add_files/add_files_after_reset_partitioned_by.test
-- Files added after resetting the partitioning in the same transaction are added like to an unpartitioned table.
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_after_reset
\! mkdir -p /tmp/pg_ducklake_testdata/upstream_add_after_reset

SELECT ducklake.raw_query($$ COPY (SELECT 9 AS id, 90 AS v) TO '/tmp/pg_ducklake_testdata/upstream_add_after_reset/plain.parquet' $$);
SELECT ducklake.raw_query($$
  COPY (SELECT 8 AS id, 80 AS v) TO '/tmp/pg_ducklake_testdata/upstream_add_after_reset/hive' (FORMAT parquet, PARTITION_BY (id)) $$);
CREATE TABLE upstream_add_after_reset (id integer, v integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_add_after_reset'::regclass);
CALL ducklake.set_partition('upstream_add_after_reset'::regclass, 'id');
INSERT INTO upstream_add_after_reset VALUES (1, 10);
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_add_after_reset' AND end_snapshot IS NULL \gset

BEGIN;
CALL ducklake.reset_partition('upstream_add_after_reset'::regclass);
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_after_reset',
    '/tmp/pg_ducklake_testdata/upstream_add_after_reset/plain.parquet', schema => 'public') $$);
COMMIT;
CALL ducklake.set_partition('upstream_add_after_reset'::regclass, 'id');
INSERT INTO upstream_add_after_reset VALUES (2, 20);

BEGIN;
CALL ducklake.reset_partition('upstream_add_after_reset'::regclass);
-- a file in a Hive directory is taken as on a table that is not partitioned
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_after_reset',
    '/tmp/pg_ducklake_testdata/upstream_add_after_reset/hive/**/*.parquet', schema => 'public', hive_partitioning => true) $$);
COMMIT;
SELECT * FROM upstream_add_after_reset ORDER BY id;
-- the inserted files keep their partitions, the added files have none
SELECT count(*) FILTER (WHERE partition_id IS NOT NULL) AS partitioned,
       count(*) FILTER (WHERE partition_id IS NULL) AS unpartitioned
FROM ducklake.ducklake_data_file WHERE table_id = :tid AND end_snapshot IS NULL;
SELECT * FROM upstream_add_after_reset WHERE id = 9;

-- a spec with a transform is reset the same way
CREATE TABLE upstream_add_after_reset_b (id integer, v integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_add_after_reset_b'::regclass);
CALL ducklake.set_partition('upstream_add_after_reset_b'::regclass, 'bucket(4, id)');
INSERT INTO upstream_add_after_reset_b VALUES (1, 10);
BEGIN;
CALL ducklake.reset_partition('upstream_add_after_reset_b'::regclass);
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_after_reset_b',
    '/tmp/pg_ducklake_testdata/upstream_add_after_reset/plain.parquet', schema => 'public') $$);
COMMIT;
SELECT * FROM upstream_add_after_reset_b ORDER BY id;

-- a rolled back reset leaves the table partitioned and adds nothing
CALL ducklake.set_partition('upstream_add_after_reset'::regclass, 'id');
BEGIN;
CALL ducklake.reset_partition('upstream_add_after_reset'::regclass);
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_after_reset',
    '/tmp/pg_ducklake_testdata/upstream_add_after_reset/plain.parquet', schema => 'public') $$);
ROLLBACK;
INSERT INTO upstream_add_after_reset VALUES (3, 30);
SELECT count(*) AS files, count(*) FILTER (WHERE partition_id IS NOT NULL) AS partitioned
FROM ducklake.ducklake_data_file WHERE table_id = :tid AND end_snapshot IS NULL;

DROP TABLE upstream_add_after_reset, upstream_add_after_reset_b;
DELETE FROM ducklake.ducklake_metadata
WHERE key = 'data_inlining_row_limit' AND scope = 'table';
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_after_reset
