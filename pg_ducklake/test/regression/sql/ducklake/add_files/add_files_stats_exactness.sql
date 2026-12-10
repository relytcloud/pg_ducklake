-- Upstream: test/sql/add_files/add_files_stats_exactness.test
-- ducklake_add_data_files records whether the parquet footer min/max stats are exact.
\! rm -rf /tmp/pg_ducklake_testdata/upstream_afse
\! mkdir -p /tmp/pg_ducklake_testdata/upstream_afse
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_afse (s text) USING ducklake;
SELECT table_id AS tid FROM ducklake.ducklake_table WHERE table_name = 'upstream_afse' AND end_snapshot IS NULL \gset
-- short strings: the parquet writer emits exact footer stats
SELECT ducklake.raw_query($$
  COPY (SELECT 'hello' s UNION ALL SELECT 'world' s) TO '/tmp/pg_ducklake_testdata/upstream_afse/exact.parquet' $$);
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_afse', '/tmp/pg_ducklake_testdata/upstream_afse/exact.parquet', schema => 'public') $$);
SELECT min_value, max_value, min_is_exact, max_is_exact FROM ducklake.ducklake_file_column_stats WHERE table_id = :tid;
-- strings above 256 bytes: the parquet writer truncates the footer stats
SELECT ducklake.raw_query($$
  COPY (SELECT 'B' || repeat('x', 300) s) TO '/tmp/pg_ducklake_testdata/upstream_afse/truncated.parquet' $$);
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_afse', '/tmp/pg_ducklake_testdata/upstream_afse/truncated.parquet', schema => 'public') $$);
SELECT min_is_exact, max_is_exact FROM ducklake.ducklake_file_column_stats WHERE table_id = :tid ORDER BY data_file_id;
-- the global merge keeps exactness per bound: the truncated file wins the min, the exact file keeps the max
SELECT min_is_exact, max_is_exact FROM ducklake.ducklake_table_column_stats WHERE table_id = :tid;
-- multiple row groups fold the flags per row group
SELECT ducklake.raw_query($$
  COPY (SELECT concat('val', range % 10) s FROM range(5000)) TO '/tmp/pg_ducklake_testdata/upstream_afse/groups.parquet' (ROW_GROUP_SIZE 2048) $$);
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_afse', '/tmp/pg_ducklake_testdata/upstream_afse/groups.parquet', schema => 'public') $$);
SELECT length(min_value) AS min_len, length(max_value) AS max_len, min_is_exact, max_is_exact
FROM ducklake.ducklake_file_column_stats WHERE table_id = :tid ORDER BY data_file_id;
DROP TABLE upstream_afse;
\! rm -rf /tmp/pg_ducklake_testdata/upstream_afse
