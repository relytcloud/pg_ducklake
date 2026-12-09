-- Upstream: test/sql/add_files/add_files_retyped_bounds.test
-- Skip: the TIMESTAMP_MS cases need a column type without PostgreSQL DDL.
-- Filters and stats on files whose columns the reader casts to the type of the table.
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_retyped
\! mkdir -p /tmp/pg_ducklake_testdata/upstream_add_retyped

SELECT ducklake.raw_query($$
  COPY (FROM (VALUES (TIMESTAMP_NS '2020-01-01 12:34:56.123456789'), (TIMESTAMP_NS '2021-01-01')) v(t))
  TO '/tmp/pg_ducklake_testdata/upstream_add_retyped/ts_ns.parquet' $$);
SELECT ducklake.raw_query($$
  COPY (FROM (VALUES (TIMESTAMPTZ_NS '2020-01-01 12:34:56.123456789+00'), (TIMESTAMPTZ_NS '2021-01-01 00:00:00+00')) v(t))
  TO '/tmp/pg_ducklake_testdata/upstream_add_retyped/tstz_ns.parquet' $$);
SELECT ducklake.raw_query($$ COPY (SELECT 0.1::FLOAT AS f) TO '/tmp/pg_ducklake_testdata/upstream_add_retyped/float.parquet' $$);
SELECT ducklake.raw_query($$
  COPY (SELECT TIMESTAMPTZ_NS '2020-01-01 12:34:56.123456789+00' AS t)
  TO '/tmp/pg_ducklake_testdata/upstream_add_retyped/tstz_ns_one.parquet' $$);

-- nanoseconds read as microseconds round
CREATE TABLE upstream_add_retyped_ts (t timestamp) USING ducklake;
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_retyped_ts',
    '/tmp/pg_ducklake_testdata/upstream_add_retyped/ts_ns.parquet', schema => 'public') $$);
SELECT count(*) FROM upstream_add_retyped_ts WHERE t = timestamp '2020-01-01 12:34:56.123457';
SELECT count(*) FROM upstream_add_retyped_ts WHERE t >= timestamp '2020-01-01 12:34:56.123457';
SELECT min(t) = timestamp '2020-01-01 12:34:56.123457' AS min_rounded,
       max(t) = timestamp '2021-01-01 00:00:00' AS max_kept FROM upstream_add_retyped_ts;

CREATE TABLE upstream_add_retyped_tstz (t timestamptz) USING ducklake;
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_retyped_tstz',
    '/tmp/pg_ducklake_testdata/upstream_add_retyped/tstz_ns.parquet', schema => 'public') $$);
SELECT count(*) FROM upstream_add_retyped_tstz WHERE t = timestamptz '2020-01-01 12:34:56.123457+00';
SELECT min(t) = timestamptz '2020-01-01 12:34:56.123457+00' AS min_rounded FROM upstream_add_retyped_tstz;

-- the max bound rounds up like the value it bounds
CREATE TABLE upstream_add_retyped_tstz_one (t timestamptz) USING ducklake;
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_retyped_tstz_one',
    '/tmp/pg_ducklake_testdata/upstream_add_retyped/tstz_ns_one.parquet', schema => 'public') $$);
SELECT count(*) FROM upstream_add_retyped_tstz_one WHERE t >= timestamptz '2020-01-01 12:34:56.123457+00';
SELECT min(t) = timestamptz '2020-01-01 12:34:56.123457+00' AS min_rounded,
       max(t) = timestamptz '2020-01-01 12:34:56.123457+00' AS max_rounded FROM upstream_add_retyped_tstz_one;

-- a FLOAT widens to the DOUBLE nearest to it
CREATE TABLE upstream_add_retyped_dbl (f double precision) USING ducklake;
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_retyped_dbl',
    '/tmp/pg_ducklake_testdata/upstream_add_retyped/float.parquet', schema => 'public') $$);
SELECT count(*) FROM upstream_add_retyped_dbl WHERE f = 0.10000000149011612;
SELECT count(*) FROM upstream_add_retyped_dbl WHERE f > 0.1;

-- the bounds are stored as values of the table type
SELECT t.table_name, s.min_value, s.max_value
FROM ducklake.ducklake_file_column_stats s JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name LIKE 'upstream_add_retyped%' AND t.end_snapshot IS NULL
ORDER BY t.table_name;

DROP TABLE upstream_add_retyped_ts, upstream_add_retyped_tstz, upstream_add_retyped_tstz_one, upstream_add_retyped_dbl;
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_retyped
