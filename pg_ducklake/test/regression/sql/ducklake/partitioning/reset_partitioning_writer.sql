-- Upstream: test/sql/partitioning/reset_partitioning_writer.test
SELECT ducklake.raw_query('SET threads = 1');
SELECT ducklake.raw_query('SET partitioned_write_flush_threshold = 1');
CREATE TABLE upstream_reset_part_writer (i bigint) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_reset_part_writer'::regclass);
CALL ducklake.set_option('parquet_row_group_size', 122880, 'upstream_reset_part_writer'::regclass);
CALL ducklake.set_option('parquet_compression', 'uncompressed', 'upstream_reset_part_writer'::regclass);
CALL ducklake.set_option('parquet_version', 1, 'upstream_reset_part_writer'::regclass);
CALL ducklake.set_option('target_file_size', '4KB', 'upstream_reset_part_writer'::regclass);
CALL ducklake.set_partition('upstream_reset_part_writer'::regclass, 'i');
BEGIN;
CALL ducklake.reset_partition('upstream_reset_part_writer'::regclass);
INSERT INTO upstream_reset_part_writer SELECT g FROM generate_series(0, 4095) AS g;
COMMIT;
SELECT count(*), min(i), max(i) FROM upstream_reset_part_writer;
SELECT count(*) FROM ducklake.list_files('upstream_reset_part_writer'::regclass);
SELECT ducklake.raw_query('RESET threads');
SELECT ducklake.raw_query('RESET partitioned_write_flush_threshold');
DROP TABLE upstream_reset_part_writer;
