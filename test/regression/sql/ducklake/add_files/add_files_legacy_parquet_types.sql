-- Upstream: test/sql/add_files/add_files_legacy_parquet_types.test
-- Skip: the INT96, converted-timestamp and fixed-length-binary cases read DuckDB parquet-testing fixtures that are not shipped with the regression data.
-- Intervals, times and decimals of added files are checked against the column types.
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_legacy_types
\! mkdir -p /tmp/pg_ducklake_testdata/upstream_add_legacy_types

-- intervals are stored with the INTERVAL converted type only
SELECT ducklake.raw_query($$
  COPY (SELECT INTERVAL 1 DAY AS iv UNION ALL SELECT INTERVAL 3 MONTH)
  TO '/tmp/pg_ducklake_testdata/upstream_add_legacy_types/interval.parquet' $$);
CREATE TABLE upstream_add_legacy_intervals (iv interval) USING ducklake;
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_legacy_intervals',
    '/tmp/pg_ducklake_testdata/upstream_add_legacy_types/interval.parquet', schema => 'public') $$);
SELECT iv FROM upstream_add_legacy_intervals ORDER BY iv;

-- TIME columns do not map to a text column
CREATE TABLE upstream_add_legacy_times (col1 text, col2 text) USING ducklake;
SELECT ducklake.raw_query($$
  COPY (SELECT TIMETZ '12:00:00+00' AS col1, TIMETZ '13:00:00+00' AS col2)
  TO '/tmp/pg_ducklake_testdata/upstream_add_legacy_types/timetz.parquet' $$);
\set VERBOSITY sqlstate
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_legacy_times',
    '/tmp/pg_ducklake_testdata/upstream_add_legacy_types/timetz.parquet', schema => 'public') $$);
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Expected VARCHAR, found type TIME%' AS time_as_text_rejected;
\set VERBOSITY default

-- a DECIMAL column only accepts DECIMAL data
SELECT ducklake.raw_query($$ COPY (SELECT 42 AS d) TO '/tmp/pg_ducklake_testdata/upstream_add_legacy_types/integer.parquet' $$);
CREATE TABLE upstream_add_legacy_decimals (d numeric(10, 2)) USING ducklake;
\set VERBOSITY sqlstate
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_legacy_decimals',
    '/tmp/pg_ducklake_testdata/upstream_add_legacy_types/integer.parquet', schema => 'public') $$);
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Expected type "DECIMAL" but found type "INTEGER"%' AS integer_as_decimal_rejected;
\set VERBOSITY default
SELECT (SELECT count(*) FROM upstream_add_legacy_times) AS times,
       (SELECT count(*) FROM upstream_add_legacy_decimals) AS decimals;

DROP TABLE upstream_add_legacy_intervals, upstream_add_legacy_times, upstream_add_legacy_decimals;
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_legacy_types
