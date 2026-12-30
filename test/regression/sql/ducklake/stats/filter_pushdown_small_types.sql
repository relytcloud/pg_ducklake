-- Upstream: test/sql/stats/filter_pushdown_small_types.test
-- Skip: PostgreSQL has no TINYINT or UBIGINT types, so those two columns are omitted.
-- Comparisons on boolean and smallint columns prune files by their stats.
CALL ducklake.set_option('data_inlining_row_limit', 0);
-- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
CREATE FUNCTION upstream_filter_small_types_plan(q text, pat text) RETURNS text LANGUAGE plpgsql AS $$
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
CREATE TABLE upstream_filter_small_types (f boolean, si smallint) USING ducklake;
INSERT INTO upstream_filter_small_types VALUES (true, 1);
INSERT INTO upstream_filter_small_types VALUES (false, 2);
SELECT * FROM upstream_filter_small_types WHERE f = true;
SELECT upstream_filter_small_types_plan(
  'SELECT * FROM upstream_filter_small_types WHERE f = true', 'Total Files Read: \d+');
SELECT * FROM upstream_filter_small_types WHERE si = 2;
SELECT upstream_filter_small_types_plan(
  'SELECT * FROM upstream_filter_small_types WHERE si = 2', 'Total Files Read: \d+');
SELECT * FROM upstream_filter_small_types WHERE si > 1;
SELECT upstream_filter_small_types_plan(
  'SELECT * FROM upstream_filter_small_types WHERE si > 1', 'Total Files Read: \d+');
SELECT * FROM upstream_filter_small_types WHERE si < 2;
SELECT upstream_filter_small_types_plan(
  'SELECT * FROM upstream_filter_small_types WHERE si < 2', 'Total Files Read: \d+');
DROP FUNCTION upstream_filter_small_types_plan;
DROP TABLE upstream_filter_small_types;
