-- Upstream: test/sql/sorted_table/sorted_by_nextval.test
-- DuckDB sequences and expression sort keys are created with DuckDB statements; they have no PostgreSQL spelling.
-- The CREATE TABLE ... SORTED BY ... AS and macro cases are omitted for the same reason.
CALL ducklake.set_option('data_inlining_row_limit', 10);
SELECT ducklake.raw_query($$ CREATE SEQUENCE memory.main.upstream_sort_seq $$);
CREATE TABLE upstream_sort_nextval (id integer) USING ducklake;
INSERT INTO upstream_sort_nextval VALUES (1);
SELECT ducklake.raw_query($$ ALTER TABLE pgducklake.public.upstream_sort_nextval SET SORTED BY (nextval('memory.main.upstream_sort_seq')) $$);
\set VERBOSITY sqlstate
INSERT INTO upstream_sort_nextval SELECT 2;
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%The sort keys of table upstream_sort_nextval use database%' AS rejected;
-- the flush registers the sequence of its sort keys with its statement and works
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_sort_nextval'::regclass) AS r;
SELECT ducklake.raw_query($$ ALTER TABLE pgducklake.public.upstream_sort_nextval SET SORTED BY (id + setval('memory.main.upstream_sort_seq', 5)) $$);
\set VERBOSITY sqlstate
INSERT INTO upstream_sort_nextval SELECT 2;
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%The sort keys of table upstream_sort_nextval use database%' AS rejected;
SELECT ducklake.raw_query($$ ALTER TABLE pgducklake.public.upstream_sort_nextval SET SORTED BY (list_transform([id], lambda id: nextval('memory.main.upstream_sort_seq'))) $$);
\set VERBOSITY sqlstate
INSERT INTO upstream_sort_nextval SELECT 2;
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%The sort keys of table upstream_sort_nextval use database%' AS rejected;
-- a prepared insert is bound again when the sort changes
CALL ducklake.reset_sort('upstream_sort_nextval'::regclass);
PREPARE upstream_sort_nextval_ins (integer) AS INSERT INTO upstream_sort_nextval VALUES ($1);
SELECT ducklake.raw_query($$ ALTER TABLE pgducklake.public.upstream_sort_nextval SET SORTED BY (nextval('memory.main.upstream_sort_seq')) $$);
\set VERBOSITY sqlstate
EXECUTE upstream_sort_nextval_ins(2);
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%The sort keys of table upstream_sort_nextval use database%' AS rejected;
DEALLOCATE upstream_sort_nextval_ins;
-- other volatile functions are fine
SELECT ducklake.raw_query($$ ALTER TABLE pgducklake.public.upstream_sort_nextval SET SORTED BY (random()) $$);
INSERT INTO upstream_sort_nextval SELECT 2;
CALL ducklake.reset_sort('upstream_sort_nextval'::regclass);
INSERT INTO upstream_sort_nextval SELECT 3;
SELECT id FROM upstream_sort_nextval ORDER BY id;
DROP TABLE upstream_sort_nextval;
SELECT ducklake.raw_query($$ DROP SEQUENCE memory.main.upstream_sort_seq $$);
CALL ducklake.set_option('data_inlining_row_limit', 0);
