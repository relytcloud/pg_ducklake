-- Upstream: test/sql/add_files/add_files_type_check_timetz.test
-- Adding Parquet files with a TIME WITH TIME ZONE column.
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_check_timetz
\! mkdir -p /tmp/pg_ducklake_testdata/upstream_add_check_timetz

SELECT ducklake.raw_query($$
  COPY (SELECT * FROM (VALUES (TIMETZ '12:00:00+00'), (TIMETZ '12:00:00+02'), (NULL)) t(col1))
  TO '/tmp/pg_ducklake_testdata/upstream_add_check_timetz/timetz.parquet' $$);
SELECT ducklake.raw_query($$
  COPY (SELECT TIME '20:12:24' AS col1) TO '/tmp/pg_ducklake_testdata/upstream_add_check_timetz/time.parquet' $$);
CREATE TABLE upstream_add_check_timetz (col1 timetz) USING ducklake;
\set VERBOSITY sqlstate
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_check_timetz',
    '/tmp/pg_ducklake_testdata/upstream_add_check_timetz/time.parquet', schema => 'public') $$);
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Expected TIME WITH TIME ZONE, found type TIME%' AS time_for_timetz_rejected;
\set VERBOSITY default
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_check_timetz',
    '/tmp/pg_ducklake_testdata/upstream_add_check_timetz/timetz.parquet', schema => 'public') $$);
-- Parquet stores TIMETZ values in UTC
SELECT col1 FROM upstream_add_check_timetz ORDER BY col1 NULLS LAST;
SELECT * FROM ducklake.query($$
  SELECT count(*) AS matching FROM pgducklake.public.upstream_add_check_timetz t
  JOIN read_parquet('/tmp/pg_ducklake_testdata/upstream_add_check_timetz/timetz.parquet') p ON t.col1 = p.col1 $$);
SELECT count(*) FROM upstream_add_check_timetz WHERE col1 > timetz '11:00:00+00';
SELECT count(*) FROM upstream_add_check_timetz WHERE col1 < timetz '09:00:00+00';

CREATE TABLE upstream_add_check_time (col1 time) USING ducklake;
\set VERBOSITY sqlstate
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_check_time',
    '/tmp/pg_ducklake_testdata/upstream_add_check_timetz/timetz.parquet', schema => 'public') $$);
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Expected TIME, found type TIME WITH TIME ZONE%' AS timetz_for_time_rejected;
\set VERBOSITY default

DROP TABLE upstream_add_check_timetz, upstream_add_check_time;
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_check_timetz
