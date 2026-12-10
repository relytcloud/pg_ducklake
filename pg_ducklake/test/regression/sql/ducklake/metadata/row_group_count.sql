-- Upstream: test/sql/metadata/row_group_count.test
-- The parquet row group count is stored in ducklake_data_file and ducklake_delete_file.
\! rm -rf /tmp/pg_ducklake_testdata/upstream_row_group_count
\! mkdir -p /tmp/pg_ducklake_testdata/upstream_row_group_count
CALL ducklake.set_option('data_inlining_row_limit', 0);
CALL ducklake.set_option('write_deletion_vectors', false);
-- a single row group
CREATE TABLE upstream_rgc_test (i integer) USING ducklake;
INSERT INTO upstream_rgc_test SELECT i FROM generate_series(0, 999) AS g(i);
SELECT f.record_count, f.row_group_count
FROM ducklake.ducklake_data_file f JOIN ducklake.ducklake_table t USING (table_id) WHERE t.table_name = 'upstream_rgc_test' AND t.end_snapshot IS NULL;
-- the delete file also has a single row group
DELETE FROM upstream_rgc_test WHERE i < 100;
SELECT f.format, f.delete_count, f.row_group_count
FROM ducklake.ducklake_delete_file f JOIN ducklake.ducklake_table t USING (table_id) WHERE t.table_name = 'upstream_rgc_test' AND t.end_snapshot IS NULL;
-- multiple row groups
CREATE TABLE upstream_rgc_multi (i integer) USING ducklake;
CALL ducklake.set_option('parquet_row_group_size', 2048, 'upstream_rgc_multi'::regclass);
INSERT INTO upstream_rgc_multi SELECT i FROM generate_series(0, 9999) AS g(i);
SELECT f.record_count, f.row_group_count > 1 AS multiple_row_groups
FROM ducklake.ducklake_data_file f JOIN ducklake.ducklake_table t USING (table_id) WHERE t.table_name = 'upstream_rgc_multi' AND t.end_snapshot IS NULL;
-- puffin deletion vectors are not parquet files: row_group_count is NULL
CREATE TABLE upstream_rgc_dv USING ducklake AS SELECT i FROM generate_series(0, 999) AS g(i);
CALL ducklake.set_option('write_deletion_vectors', true);
DELETE FROM upstream_rgc_dv WHERE i % 2 = 0;
SELECT f.format, f.delete_count, f.row_group_count
FROM ducklake.ducklake_delete_file f JOIN ducklake.ducklake_table t USING (table_id) WHERE t.table_name = 'upstream_rgc_dv' AND t.end_snapshot IS NULL;
CALL ducklake.set_option('write_deletion_vectors', false);
-- ducklake_add_data_files reads the row group count from the parquet footer
SELECT ducklake.raw_query($$
  COPY (FROM range(10000) t(i)) TO '/tmp/pg_ducklake_testdata/upstream_row_group_count/added_file.parquet' (ROW_GROUP_SIZE 2048) $$);
CREATE TABLE upstream_rgc_added (i bigint) USING ducklake;
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_rgc_added',
    '/tmp/pg_ducklake_testdata/upstream_row_group_count/added_file.parquet', schema => 'public') $$);
SELECT r['num_row_groups']::bigint AS added_rg_count FROM ducklake.query($$
  SELECT num_row_groups FROM parquet_file_metadata('/tmp/pg_ducklake_testdata/upstream_row_group_count/added_file.parquet') $$) r \gset
SELECT f.record_count, f.row_group_count > 1 AS multiple_row_groups, f.row_group_count = :added_rg_count AS matches_footer
FROM ducklake.ducklake_data_file f JOIN ducklake.ducklake_table t USING (table_id) WHERE t.table_name = 'upstream_rgc_added' AND t.end_snapshot IS NULL;
-- the compacted file gets its own row group count
CREATE TABLE upstream_rgc_compact (i integer) USING ducklake;
INSERT INTO upstream_rgc_compact SELECT i FROM generate_series(0, 99) AS g(i);
INSERT INTO upstream_rgc_compact SELECT i FROM generate_series(100, 199) AS g(i);
SELECT * FROM ducklake.merge_adjacent_files('upstream_rgc_compact'::regclass);
SELECT r['data_file'] AS compacted_file FROM ducklake.list_files('upstream_rgc_compact'::regclass) r \gset
\set footer_query 'SELECT num_row_groups FROM parquet_file_metadata(' :'compacted_file' ')'
SELECT r['num_row_groups']::bigint AS compacted_rg_count
FROM ducklake.query(:'footer_query') r \gset
SELECT f.record_count, f.row_group_count = :compacted_rg_count AS matches_footer
FROM ducklake.ducklake_data_file f JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_rgc_compact' AND t.end_snapshot IS NULL AND f.end_snapshot IS NULL;
-- flushing inlined data writes parquet files with a row group count
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_rgc_inline (i integer) USING ducklake;
INSERT INTO upstream_rgc_inline VALUES (1), (2), (3);
SELECT count(*) FROM ducklake.ducklake_data_file f JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_rgc_inline' AND t.end_snapshot IS NULL;
SELECT r['rows_flushed'] AS rows_flushed FROM ducklake.flush_inlined_data('upstream_rgc_inline'::regclass) r;
SELECT f.record_count, f.row_group_count
FROM ducklake.ducklake_data_file f JOIN ducklake.ducklake_table t USING (table_id) WHERE t.table_name = 'upstream_rgc_inline' AND t.end_snapshot IS NULL;
DROP TABLE upstream_rgc_test, upstream_rgc_multi, upstream_rgc_dv, upstream_rgc_added, upstream_rgc_compact,
  upstream_rgc_inline;
DELETE FROM ducklake.ducklake_metadata WHERE key = 'parquet_row_group_size' AND scope = 'table';
CALL ducklake.set_option('data_inlining_row_limit', 0);
\! rm -rf /tmp/pg_ducklake_testdata/upstream_row_group_count
