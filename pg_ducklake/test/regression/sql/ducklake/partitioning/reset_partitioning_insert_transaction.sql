-- Upstream: test/sql/partitioning/reset_partitioning_insert_transaction.test
CREATE TABLE upstream_reset_part_ins (id integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_reset_part_ins'::regclass);
CALL ducklake.set_partition('upstream_reset_part_ins'::regclass, 'id');
SELECT table_id AS tid FROM ducklake.ducklake_table WHERE table_name = 'upstream_reset_part_ins' AND end_snapshot IS NULL \gset
INSERT INTO upstream_reset_part_ins VALUES (1);
BEGIN;
INSERT INTO upstream_reset_part_ins VALUES (2);
CALL ducklake.reset_partition('upstream_reset_part_ins'::regclass);
INSERT INTO upstream_reset_part_ins VALUES (3);
COMMIT;
SELECT * FROM upstream_reset_part_ins ORDER BY id;
SELECT count(*) FILTER (WHERE partition_id IS NOT NULL) AS partitioned_files, count(*) FILTER (WHERE partition_id IS NULL) AS unpartitioned_files
FROM ducklake.ducklake_data_file WHERE end_snapshot IS NULL AND table_id = :tid;
SELECT count(*) AS active_partition_columns
FROM ducklake.ducklake_partition_info JOIN ducklake.ducklake_partition_column USING (partition_id, table_id)
WHERE end_snapshot IS NULL AND table_id = :tid;
SELECT count(*) AS files_with_unknown_spec FROM ducklake.ducklake_data_file f
WHERE f.table_id = :tid AND f.partition_id IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM ducklake.ducklake_partition_info p WHERE p.partition_id = f.partition_id AND p.table_id = f.table_id);
CALL ducklake.recycle_ddb();
INSERT INTO upstream_reset_part_ins VALUES (4);
SELECT * FROM upstream_reset_part_ins ORDER BY id;
SELECT count(*) FILTER (WHERE partition_id IS NOT NULL) AS partitioned_files, count(*) FILTER (WHERE partition_id IS NULL) AS unpartitioned_files
FROM ducklake.ducklake_data_file WHERE end_snapshot IS NULL AND table_id = :tid;
DROP TABLE upstream_reset_part_ins;
