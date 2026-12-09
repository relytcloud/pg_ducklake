-- Upstream: test/sql/add_files/add_files_hive_identity_after_transform_collision.test
-- Hive keys of identity partitions renamed after an earlier transform with the same name.
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_hive_identity

CREATE TABLE upstream_add_hive_identity (year integer, dt date, v integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_add_hive_identity'::regclass);
CALL ducklake.set_partition('upstream_add_hive_identity'::regclass, 'year(dt)', 'year');
INSERT INTO upstream_add_hive_identity VALUES (1, '2020-05-05', 10);
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_add_hive_identity' AND end_snapshot IS NULL \gset
SELECT substring(path from 'year=[0-9]+/[a-z_]+=[0-9]+') FROM ducklake.ducklake_data_file WHERE table_id = :tid;
SELECT ducklake.raw_query($$
  COPY (SELECT DATE '2021-03-03' AS dt, 20 AS v, 2021 AS year, 5 AS year_year)
  TO '/tmp/pg_ducklake_testdata/upstream_add_hive_identity' (FORMAT parquet, PARTITION_BY (year, year_year)) $$);
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_hive_identity',
    '/tmp/pg_ducklake_testdata/upstream_add_hive_identity/year=2021/year_year=5/*.parquet', schema => 'public', hive_partitioning => true) $$);
SELECT partition_key_index, partition_value FROM ducklake.ducklake_file_partition_value
WHERE data_file_id = (SELECT max(data_file_id) FROM ducklake.ducklake_data_file WHERE table_id = :tid)
ORDER BY 1, 2;
SELECT year, dt, v FROM upstream_add_hive_identity ORDER BY dt;
SELECT year, dt, v FROM upstream_add_hive_identity WHERE year = 5;
SELECT dt, v FROM upstream_add_hive_identity ORDER BY dt;

DROP TABLE upstream_add_hive_identity;
DELETE FROM ducklake.ducklake_metadata
WHERE key = 'data_inlining_row_limit' AND scope = 'table';
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_hive_identity
