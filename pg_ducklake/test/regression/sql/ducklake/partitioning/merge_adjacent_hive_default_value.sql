-- Upstream: test/sql/partitioning/merge_adjacent_hive_default_value.test
CREATE TABLE upstream_merge_hive_default (id integer, tag text) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_merge_hive_default'::regclass);
CALL ducklake.set_partition('upstream_merge_hive_default'::regclass, 'tag');
INSERT INTO upstream_merge_hive_default VALUES (1, '__HIVE_DEFAULT_PARTITION__'), (2, NULL);
INSERT INTO upstream_merge_hive_default VALUES (3, '__HIVE_DEFAULT_PARTITION__'), (4, NULL);
SELECT count(*) AS merged_tables FROM ducklake.merge_adjacent_files('upstream_merge_hive_default'::regclass);
SELECT * FROM ducklake.query($$
  SELECT count(*) AS files, count(DISTINCT parse_dirpath(data_file)) AS directories,
         count(*) FILTER (contains(data_file, 'tag=%5F_HIVE_DEFAULT_PARTITION__')) AS escaped_value_dirs
  FROM ducklake_list_files('pgducklake', 'upstream_merge_hive_default', schema => 'public') $$);
SELECT id, tag FROM upstream_merge_hive_default ORDER BY id;
SELECT count(*) FROM upstream_merge_hive_default WHERE tag IS NULL;
DROP TABLE upstream_merge_hive_default;
