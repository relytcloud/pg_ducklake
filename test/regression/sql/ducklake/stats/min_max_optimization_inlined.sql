-- Upstream: test/sql/stats/min_max_optimization_inlined.test
-- MIN/MAX fold from metadata for committed inlined data, before and after a flush.
CALL ducklake.set_option('data_inlining_row_limit', 100);
-- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
CREATE FUNCTION upstream_min_max_inlined_plan(q text, pat text) RETURNS text LANGUAGE plpgsql AS $$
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
CREATE TABLE upstream_min_max_inlined USING ducklake AS SELECT i FROM generate_series(10, 59) AS g(i);
SELECT min(i), max(i), count(*) FROM upstream_min_max_inlined;
SELECT upstream_min_max_inlined_plan(
  'SELECT min(i), max(i) FROM upstream_min_max_inlined', 'Table Scan') IS NULL AS folded;
INSERT INTO upstream_min_max_inlined VALUES (5), (100);
SELECT min(i), max(i), count(*) FROM upstream_min_max_inlined;
SELECT upstream_min_max_inlined_plan(
  'SELECT min(i), max(i) FROM upstream_min_max_inlined', 'Table Scan') IS NULL AS folded;
SELECT * FROM ducklake.flush_inlined_data('upstream_min_max_inlined'::regclass);
SELECT min(i), max(i), count(*) FROM upstream_min_max_inlined;
SELECT upstream_min_max_inlined_plan(
  'SELECT min(i), max(i) FROM upstream_min_max_inlined', 'Table Scan') IS NULL AS folded;
DROP FUNCTION upstream_min_max_inlined_plan;
DROP TABLE upstream_min_max_inlined;
CALL ducklake.set_option('data_inlining_row_limit', 0);
