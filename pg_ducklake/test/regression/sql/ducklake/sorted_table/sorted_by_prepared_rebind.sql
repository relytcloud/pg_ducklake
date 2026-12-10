-- Upstream: test/sql/sorted_table/sorted_by_prepared_rebind.test
-- The session-dependent sort key is set with DuckDB's ALTER TABLE: ducklake.set_sort only takes plain columns.
CALL ducklake.set_option('data_inlining_row_limit', 0);
SELECT ducklake.raw_query($$ SET VARIABLE allow_sort = true $$);
CREATE TABLE upstream_sort_rebind (i integer) USING ducklake;
SELECT ducklake.raw_query($$
  ALTER TABLE pgducklake.public.upstream_sort_rebind
  SET SORTED BY (CASE WHEN getvariable('allow_sort') THEN i ELSE error('sort disabled') END)
$$);
PREPARE upstream_sort_rebind_ins AS INSERT INTO upstream_sort_rebind VALUES (1);
EXECUTE upstream_sort_rebind_ins;
SELECT ducklake.raw_query($$ SET VARIABLE allow_sort = false $$);
\set VERBOSITY sqlstate
EXECUTE upstream_sort_rebind_ins;
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%sort disabled%' AS sort_disabled;
\set VERBOSITY sqlstate
INSERT INTO upstream_sort_rebind VALUES (3);
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%sort disabled%' AS sort_disabled;
SELECT ducklake.raw_query($$ SET VARIABLE allow_sort = true $$);
EXECUTE upstream_sort_rebind_ins;
SELECT i FROM upstream_sort_rebind ORDER BY i;
DEALLOCATE upstream_sort_rebind_ins;
SELECT ducklake.raw_query($$ RESET VARIABLE allow_sort $$);
DROP TABLE upstream_sort_rebind;
