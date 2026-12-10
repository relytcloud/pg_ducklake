-- Upstream: test/sql/add_files/add_files_equivalent_path_duplicate.test
-- Adding data files deduplicates equivalent local file paths.
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_equivalent_path
\! mkdir -p /tmp/pg_ducklake_testdata/upstream_add_equivalent_path

SELECT ducklake.raw_query($$
  COPY (SELECT 42::INT AS i) TO '/tmp/pg_ducklake_testdata/upstream_add_equivalent_path/one.parquet' (FORMAT parquet) $$);
CREATE TABLE upstream_add_exact_repeat (i integer) USING ducklake;
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_exact_repeat', [
    '/tmp/pg_ducklake_testdata/upstream_add_equivalent_path/one.parquet',
    '/tmp/pg_ducklake_testdata/upstream_add_equivalent_path/one.parquet'], schema => 'public') $$);
SELECT count(*) FROM upstream_add_exact_repeat;

CREATE TABLE upstream_add_equivalent_repeat (i integer) USING ducklake;
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_equivalent_repeat', [
    '/tmp/pg_ducklake_testdata/upstream_add_equivalent_path/./one.parquet',
    '/tmp/pg_ducklake_testdata/upstream_add_equivalent_path/one.parquet'], schema => 'public') $$);
SELECT count(*) FROM upstream_add_equivalent_repeat;
SELECT count(*) AS files, count(*) FILTER (WHERE path LIKE '%/./%') AS non_canonical
FROM ducklake.ducklake_data_file
WHERE table_id = (SELECT table_id FROM ducklake.ducklake_table
                  WHERE table_name = 'upstream_add_equivalent_repeat' AND end_snapshot IS NULL);

DROP TABLE upstream_add_exact_repeat, upstream_add_equivalent_repeat;
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_equivalent_path
