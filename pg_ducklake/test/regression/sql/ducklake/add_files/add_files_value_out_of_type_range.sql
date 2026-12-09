-- Upstream: test/sql/add_files/add_files_value_out_of_type_range.test
-- Skip: the TIMESTAMP_MS/TIMESTAMP_S and nested STRUCT cases need column types without PostgreSQL DDL.
-- A file with a value that does not fit the type of the table is not added.
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_out_of_range
\! mkdir -p /tmp/pg_ducklake_testdata/upstream_add_out_of_range

-- a decimal with fewer integer digits holds only some values of the file
SELECT ducklake.raw_query($$
  COPY (SELECT 999.9::DECIMAL(4,1) AS x) TO '/tmp/pg_ducklake_testdata/upstream_add_out_of_range/decimal_large.parquet' $$);
SELECT ducklake.raw_query($$
  COPY (SELECT 99.9::DECIMAL(4,1) AS x) TO '/tmp/pg_ducklake_testdata/upstream_add_out_of_range/decimal_small.parquet' $$);
CREATE TABLE upstream_add_out_of_range (x numeric(4, 2)) USING ducklake;
\set VERBOSITY sqlstate
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_out_of_range',
    '/tmp/pg_ducklake_testdata/upstream_add_out_of_range/decimal_large.parquet', schema => 'public') $$);
SELECT :'LAST_ERROR_MESSAGE' LIKE '%The value 999.9 of type DECIMAL(4,1) in the file does not fit type DECIMAL(4,2)%'
    AS large_value_rejected;
\set VERBOSITY default
SELECT count(*) FROM upstream_add_out_of_range;
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_out_of_range',
    '/tmp/pg_ducklake_testdata/upstream_add_out_of_range/decimal_small.parquet', schema => 'public') $$);
SELECT x FROM upstream_add_out_of_range;

DROP TABLE upstream_add_out_of_range;
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_out_of_range
