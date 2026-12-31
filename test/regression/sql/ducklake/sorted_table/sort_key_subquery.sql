-- Upstream: test/sql/sorted_table/sort_key_subquery.test
-- Expression sort keys are set with DuckDB's ALTER TABLE: ducklake.set_sort only takes plain columns.
-- The macro-expansion case is omitted: CREATE MACRO has no PostgreSQL spelling.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_sort_subq_w (i integer) USING ducklake;
SELECT ducklake.raw_query($$ ALTER TABLE pgducklake.public.upstream_sort_subq_w SET SORTED BY (row_number() OVER ()) $$);
\set VERBOSITY sqlstate
INSERT INTO upstream_sort_subq_w SELECT 1;
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%window functions are not allowed in ORDER_BY%' AS window_rejected;
CREATE TABLE upstream_sort_subq_s (i integer) USING ducklake;
SELECT ducklake.raw_query($$ ALTER TABLE pgducklake.public.upstream_sort_subq_s SET SORTED BY (i + (SELECT 0)) $$);
\set VERBOSITY sqlstate
INSERT INTO upstream_sort_subq_s SELECT 1;
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Binder Error%' AS subquery_rejected;
SELECT count(*) FROM upstream_sort_subq_s;
CALL ducklake.reset_sort('upstream_sort_subq_s'::regclass);
INSERT INTO upstream_sort_subq_s SELECT 1;
SELECT i FROM upstream_sort_subq_s;
DROP TABLE upstream_sort_subq_w, upstream_sort_subq_s;
CALL ducklake.set_option('data_inlining_row_limit', 0);
