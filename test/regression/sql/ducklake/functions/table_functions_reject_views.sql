-- Upstream: test/sql/functions/table_functions_reject_views.test
-- DuckLake table functions that take a table name reject views.
-- A view over a DuckLake table is a PostgreSQL view, which the DuckLake catalog does not know.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE SCHEMA upstream_reject_views;
CREATE TABLE upstream_reject_views.t (i integer) USING ducklake;
INSERT INTO upstream_reject_views.t VALUES (1);
CREATE VIEW upstream_reject_views.v AS SELECT * FROM upstream_reject_views.t;

SELECT * FROM ducklake.merge_adjacent_files('upstream_reject_views.v'::regclass);
SELECT * FROM ducklake.rewrite_data_files('upstream_reject_views.v'::regclass);
SELECT * FROM ducklake.list_files('upstream_reject_views.v'::regclass);
SELECT * FROM ducklake.flush_inlined_data('upstream_reject_views.v'::regclass);
\set VERBOSITY sqlstate
CALL ducklake.set_option('parquet_compression', 'zstd', 'upstream_reject_views.v'::regclass);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.merge_adjacent_files('upstream_reject_views', 'v');
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.rewrite_data_files('upstream_reject_views', 'v');
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.list_files('upstream_reject_views', 'v');
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.flush_inlined_data('upstream_reject_views', 'v');
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.merge_adjacent_files('upstream_reject_views', '');
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.rewrite_data_files('upstream_reject_views', '');
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_add_data_files('pgducklake', 'v', 'upstream_missing.parquet', schema => 'upstream_reject_views')$$);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;

-- scopes that cover the view skip it
CALL ducklake.set_option('data_inlining_row_limit', 5, 'upstream_reject_views'::regnamespace);
SELECT count(*) >= 0 AS ok FROM ducklake.merge_adjacent_files();
SELECT count(*) >= 0 AS ok FROM ducklake.flush_inlined_data();
SELECT * FROM upstream_reject_views.v;

DELETE FROM ducklake.ducklake_metadata m USING ducklake.ducklake_schema s
WHERE m.scope = 'schema' AND m.scope_id = s.schema_id AND s.schema_name = 'upstream_reject_views';
DROP VIEW upstream_reject_views.v;
DROP TABLE upstream_reject_views.t;
DROP SCHEMA upstream_reject_views;
