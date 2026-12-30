-- Upstream: test/sql/stats/filter_pushdown_all_null_files.test
-- Files holding only NULLs are kept for filters a NULL row satisfies.
CALL ducklake.set_option('data_inlining_row_limit', 0);
-- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
CREATE FUNCTION upstream_all_null_files_plan(q text, pat text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE line text; plan text;
BEGIN
  FOR i IN 1..2 LOOP
    plan := '';
    FOR line IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) ' || q LOOP
      plan := plan || line || E'\n';
    END LOOP;
  END LOOP;
  RETURN substring(plan from pat);
END $$;
CREATE TABLE upstream_all_null_files (a integer) USING ducklake;
INSERT INTO upstream_all_null_files SELECT i FROM generate_series(1, 100) AS g(i);
INSERT INTO upstream_all_null_files SELECT i FROM generate_series(101, 200) AS g(i);
INSERT INTO upstream_all_null_files VALUES (NULL);
SELECT upstream_all_null_files_plan(
  'SELECT count(*) FROM upstream_all_null_files WHERE a = 50', 'Total Files Read: \d+');
SELECT count(*) FROM upstream_all_null_files WHERE a >= 30 OR a IS NULL;
SELECT count(*) FROM upstream_all_null_files WHERE a = 50 OR a IS NULL;
SELECT count(*) FROM upstream_all_null_files WHERE a IS NULL;
DROP FUNCTION upstream_all_null_files_plan;
DROP TABLE upstream_all_null_files;
