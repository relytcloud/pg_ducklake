-- Upstream: test/sql/stats/min_max_optimization_deletes.test
-- MIN/MAX fall back to scanning, but stay correct, while deletes exist.
CALL ducklake.set_option('data_inlining_row_limit', 100);
-- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
CREATE FUNCTION upstream_min_max_deletes_plan(q text, pat text) RETURNS text LANGUAGE plpgsql AS $$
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
CREATE TABLE upstream_min_max_deletes (i integer) USING ducklake;
CALL ducklake.set_option('rewrite_delete_threshold', 0, 'upstream_min_max_deletes'::regclass);
INSERT INTO upstream_min_max_deletes SELECT i FROM generate_series(1, 100) AS g(i);
SELECT * FROM ducklake.flush_inlined_data('upstream_min_max_deletes'::regclass);
SELECT min(i), max(i), count(*) FROM upstream_min_max_deletes;
SELECT upstream_min_max_deletes_plan(
  'SELECT min(i) FROM upstream_min_max_deletes', 'Table Scan') IS NULL AS folded;
DELETE FROM upstream_min_max_deletes WHERE i = 1;
SELECT min(i), max(i), count(*) FROM upstream_min_max_deletes;
SELECT upstream_min_max_deletes_plan(
  'SELECT min(i) FROM upstream_min_max_deletes', 'Table Scan') IS NULL AS folded;
SELECT upstream_min_max_deletes_plan(
  'SELECT count(*) FROM upstream_min_max_deletes', 'Table Scan') IS NULL AS folded;
DELETE FROM upstream_min_max_deletes WHERE i = 100;
SELECT min(i), max(i), count(*) FROM upstream_min_max_deletes;
-- Rewriting the deletes away makes MIN/MAX fold once more.
SELECT count(*) AS rewritten FROM ducklake.rewrite_data_files('upstream_min_max_deletes'::regclass);
SELECT min(i), max(i), count(*) FROM upstream_min_max_deletes;
SELECT upstream_min_max_deletes_plan(
  'SELECT min(i), max(i) FROM upstream_min_max_deletes', 'Table Scan') IS NULL AS folded;
-- Inlined deletes.
CREATE TABLE upstream_min_max_deletes_small (i integer) USING ducklake;
INSERT INTO upstream_min_max_deletes_small SELECT i FROM generate_series(1, 50) AS g(i);
SELECT upstream_min_max_deletes_plan(
  'SELECT min(i) FROM upstream_min_max_deletes_small', 'Table Scan') IS NULL AS folded;
DELETE FROM upstream_min_max_deletes_small WHERE i = 1;
SELECT min(i), max(i), count(*) FROM upstream_min_max_deletes_small;
SELECT upstream_min_max_deletes_plan(
  'SELECT min(i) FROM upstream_min_max_deletes_small', 'Table Scan') IS NULL AS folded;
SELECT upstream_min_max_deletes_plan(
  'SELECT count(*) FROM upstream_min_max_deletes_small', 'Table Scan') IS NULL AS folded;
DROP FUNCTION upstream_min_max_deletes_plan;
DROP TABLE upstream_min_max_deletes;
DROP TABLE upstream_min_max_deletes_small;
CALL ducklake.set_option('data_inlining_row_limit', 0);
