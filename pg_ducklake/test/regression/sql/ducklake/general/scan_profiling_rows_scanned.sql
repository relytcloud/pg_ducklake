-- Upstream: test/sql/general/scan_profiling_rows_scanned.test
-- The profiler reports the rows a DuckLake scan reads from data files and inlined data.
-- The profiled scan runs through ducklake.raw_query, where DuckDB writes the profiling output.
CALL ducklake.set_option('data_inlining_row_limit', 10);
-- written to a data file
CREATE TABLE upstream_rows_scanned USING ducklake AS SELECT g AS i FROM generate_series(0, 999) AS g;
-- inlined in the catalog
INSERT INTO upstream_rows_scanned VALUES (1000), (1001), (1002);
SELECT count(*) AS data_files FROM ducklake.list_files('upstream_rows_scanned'::regclass);

SELECT value || 'upstream_rows_scanned.json' AS profile
FROM ducklake.options() WHERE option_name = 'data_path' \gset
SELECT format('PRAGMA profiling_output = %L', :'profile') AS output_query,
       format('SELECT "query".total_rows_scanned FROM read_json(%L)', :'profile') AS read_query \gset
SELECT ducklake.raw_query($$PRAGMA enable_profiling = 'json'$$);
SELECT ducklake.raw_query(:'output_query');
SELECT ducklake.raw_query($$SET tracked_metrics = ['operator.rows_scanned', 'query.total_rows_scanned']$$);
SELECT ducklake.raw_query($$SELECT * FROM pgducklake.public.upstream_rows_scanned$$);
SELECT ducklake.raw_query($$PRAGMA disable_profiling$$);
SELECT ducklake.raw_query($$RESET tracked_metrics$$);
SELECT ducklake.raw_query($$RESET profiling_output$$);
SELECT * FROM ducklake.query(:'read_query');

DROP TABLE upstream_rows_scanned;
CALL ducklake.set_option('data_inlining_row_limit', 0);
