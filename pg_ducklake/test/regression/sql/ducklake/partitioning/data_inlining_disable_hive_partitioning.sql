-- Upstream: test/sql/partitioning/data_inlining_disable_hive_partitioning.test
CREATE TABLE upstream_inlined_hiveless (part_key integer, vals text) USING ducklake;
-- disable hive style partitioning
CALL ducklake.set_option('hive_file_pattern', false, 'upstream_inlined_hiveless'::regclass);
-- enable inlining
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_inlined_hiveless'::regclass);
CALL ducklake.set_partition('upstream_inlined_hiveless'::regclass, 'part_key');
-- insert data with two partitions
INSERT INTO upstream_inlined_hiveless SELECT g % 2, concat('thisisastring_', g) FROM generate_series(0, 4) AS g;
-- should be no files output
SELECT fpv.partition_value, count(DISTINCT df.path) AS files
FROM ducklake.ducklake_data_file df
JOIN ducklake.ducklake_table t ON t.table_id = df.table_id
JOIN ducklake.ducklake_file_partition_value fpv ON fpv.table_id = t.table_id AND fpv.data_file_id = df.data_file_id
WHERE t.table_name = 'upstream_inlined_hiveless'
GROUP BY 1 ORDER BY 1;
SELECT count(*) AS flushed_tables FROM ducklake.flush_inlined_data('upstream_inlined_hiveless'::regclass);
-- should be two flat files that do not follow hive style
SELECT fpv.partition_value, count(DISTINCT df.path) AS files, bool_or(df.path LIKE '%part_key=%') AS hive_style
FROM ducklake.ducklake_data_file df
JOIN ducklake.ducklake_table t ON t.table_id = df.table_id
JOIN ducklake.ducklake_file_partition_value fpv ON fpv.table_id = t.table_id AND fpv.data_file_id = df.data_file_id
WHERE t.table_name = 'upstream_inlined_hiveless'
GROUP BY 1 ORDER BY 1;
-- data reads back
SELECT * FROM upstream_inlined_hiveless ORDER BY part_key, vals;
DROP TABLE upstream_inlined_hiveless;
