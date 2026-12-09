-- Upstream: test/sql/add_files/add_files_timetz.test
-- Add a Parquet file with a TIMETZ column, as DuckDB and DuckLake write it, to a timetz column.
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_timetz
\! mkdir -p /tmp/pg_ducklake_testdata/upstream_add_timetz

CREATE TABLE upstream_add_timetz (t timetz) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_add_timetz'::regclass);
INSERT INTO upstream_add_timetz VALUES ('10:00:00+00');
SELECT ducklake.raw_query($$
  COPY (SELECT TIMETZ '12:00:00+00' AS t) TO '/tmp/pg_ducklake_testdata/upstream_add_timetz/timetz.parquet' $$);
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_timetz',
    '/tmp/pg_ducklake_testdata/upstream_add_timetz/timetz.parquet', schema => 'public') $$);
SELECT t FROM upstream_add_timetz ORDER BY t;

DROP TABLE upstream_add_timetz;
DELETE FROM ducklake.ducklake_metadata
WHERE key = 'data_inlining_row_limit' AND scope = 'table';
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_timetz
