-- Upstream: test/sql/general/ducklake_scan_direct_call.test
-- Calling ducklake_scan directly raises a regular error.
SELECT value || 'upstream_scan_direct_call.parquet' AS file
FROM ducklake.options() WHERE option_name = 'data_path' \gset
SELECT format('COPY (SELECT 42 AS x) TO %L', :'file') AS copy_query,
       format('SELECT * FROM ducklake_scan(%L)', :'file') AS scan_query,
       format('SELECT x FROM parquet_scan(%L)', :'file') AS parquet_query \gset
SELECT ducklake.raw_query(:'copy_query');

\set VERBOSITY sqlstate
SELECT * FROM ducklake.query(:'scan_query');
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;

SELECT * FROM ducklake.query(:'parquet_query');
SELECT r['x']::integer AS x FROM ducklake.read_parquet(:'file') AS r;

\set VERBOSITY sqlstate
SELECT * FROM ducklake.query(:'scan_query');
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
