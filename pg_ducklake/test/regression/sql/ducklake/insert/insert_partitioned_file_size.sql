-- Upstream: test/sql/insert/insert_partitioned_file_size.test
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_part_file_size (part_key integer, id integer, s text) USING ducklake;
CALL ducklake.set_option('parquet_compression', 'uncompressed', 'upstream_part_file_size'::regclass);
CALL ducklake.set_option('parquet_row_group_size', '2500', 'upstream_part_file_size'::regclass);
CALL ducklake.set_partition('upstream_part_file_size'::regclass, 'part_key');
CALL ducklake.set_option('target_file_size', '16KB', 'upstream_part_file_size'::regclass);
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_part_file_size' AND end_snapshot IS NULL \gset
INSERT INTO upstream_part_file_size SELECT i % 2, i, repeat('x', 100) FROM generate_series(0, 39999) AS g(i);
-- data round-trips correctly
SELECT count(*), sum(id) FROM upstream_part_file_size;
-- both partitions rotated into 5 files each
SELECT pv.partition_value, count(*) AS files
FROM ducklake.ducklake_data_file f JOIN ducklake.ducklake_file_partition_value pv USING (data_file_id)
WHERE f.table_id = :tid AND f.end_snapshot IS NULL GROUP BY 1 ORDER BY 1;
DROP TABLE upstream_part_file_size;
DELETE FROM ducklake.ducklake_metadata WHERE scope = 'table' AND scope_id = :tid;
