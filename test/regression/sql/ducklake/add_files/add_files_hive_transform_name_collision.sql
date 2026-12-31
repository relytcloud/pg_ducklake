-- Upstream: test/sql/add_files/add_files_hive_transform_name_collision.test
-- Hive keys of transform partitions that collide with identity partition names.
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_hive_collision

CREATE TABLE upstream_add_hive_collision (year integer, dt date, v integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_add_hive_collision'::regclass);
CALL ducklake.set_partition('upstream_add_hive_collision'::regclass, 'year', 'year(dt)');
INSERT INTO upstream_add_hive_collision VALUES (1, '2020-05-05', 10);
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_add_hive_collision' AND end_snapshot IS NULL \gset
SELECT substring(path from 'year=[0-9]+/[a-z_]+=[0-9]+') FROM ducklake.ducklake_data_file WHERE table_id = :tid;
SELECT ducklake.raw_query($$
  COPY (SELECT DATE '2021-03-03' AS dt, 20 AS v, 5 AS year, 2021 AS year_dt)
  TO '/tmp/pg_ducklake_testdata/upstream_add_hive_collision' (FORMAT parquet, PARTITION_BY (year, year_dt)) $$);
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_hive_collision',
    '/tmp/pg_ducklake_testdata/upstream_add_hive_collision/year=5/year_dt=2021/*.parquet', schema => 'public', hive_partitioning => true) $$);
SELECT partition_key_index, partition_value FROM ducklake.ducklake_file_partition_value
WHERE data_file_id = (SELECT max(data_file_id) FROM ducklake.ducklake_data_file WHERE table_id = :tid)
ORDER BY 1, 2;
SELECT * FROM upstream_add_hive_collision WHERE extract(year FROM dt) = 2021;

DROP TABLE upstream_add_hive_collision;
DELETE FROM ducklake.ducklake_metadata
WHERE key = 'data_inlining_row_limit' AND scope = 'table';
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_hive_collision
