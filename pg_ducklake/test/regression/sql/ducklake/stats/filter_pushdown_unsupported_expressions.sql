-- Upstream: test/sql/stats/filter_pushdown_unsupported_expressions.test
-- Skip: PostgreSQL text cannot hold chr(0), so the unprintable string constant case is omitted.
-- Filters that cannot be checked against column stats read every file; the rest still prune.
CALL ducklake.set_option('data_inlining_row_limit', 0);
-- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
CREATE FUNCTION upstream_unsupported_expr_plan(q text, pat text) RETURNS text LANGUAGE plpgsql AS $$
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
CREATE TABLE upstream_unsupported_expr (i integer, j integer, b bytea, s text) USING ducklake;
INSERT INTO upstream_unsupported_expr VALUES (1, 10, '\x01', 'a');
INSERT INTO upstream_unsupported_expr VALUES (2, 20, '\x02', 'b');
SELECT i FROM upstream_unsupported_expr WHERE b = '\x01'::bytea;
SELECT upstream_unsupported_expr_plan(
  $$SELECT i FROM upstream_unsupported_expr WHERE b = '\x01'::bytea$$, 'Total Files Read: \d+');
SELECT i FROM upstream_unsupported_expr WHERE i IS DISTINCT FROM 1;
SELECT upstream_unsupported_expr_plan(
  'SELECT i FROM upstream_unsupported_expr WHERE i IS DISTINCT FROM 1', 'Total Files Read: \d+');
SELECT i FROM upstream_unsupported_expr WHERE (i + 1) IS NULL OR j = 10;
SELECT upstream_unsupported_expr_plan(
  'SELECT i FROM upstream_unsupported_expr WHERE (i + 1) IS NULL OR j = 10', 'Total Files Read: \d+');
SELECT i FROM upstream_unsupported_expr WHERE (i + 1) IS NOT NULL OR j = 10 ORDER BY i;
SELECT upstream_unsupported_expr_plan(
  'SELECT i FROM upstream_unsupported_expr WHERE (i + 1) IS NOT NULL OR j = 10', 'Total Files Read: \d+');
SELECT i FROM upstream_unsupported_expr WHERE (i + 1) IN (2, 5) OR j = 10;
SELECT upstream_unsupported_expr_plan(
  'SELECT i FROM upstream_unsupported_expr WHERE (i + 1) IN (2, 5) OR j = 10', 'Total Files Read: \d+');
SELECT i FROM upstream_unsupported_expr WHERE i IN (5, i + 1) OR j = 10;
SELECT upstream_unsupported_expr_plan(
  'SELECT i FROM upstream_unsupported_expr WHERE i IN (5, i + 1) OR j = 10', 'Total Files Read: \d+');
SELECT i FROM upstream_unsupported_expr WHERE i IN (1, NULL) OR j = 10;
SELECT upstream_unsupported_expr_plan(
  'SELECT i FROM upstream_unsupported_expr WHERE i IN (1, NULL) OR j = 10', 'Total Files Read: \d+');
SELECT i FROM upstream_unsupported_expr WHERE b IN ('\x01'::bytea, '\x03'::bytea) OR j = 10;
SELECT upstream_unsupported_expr_plan(
  $$SELECT i FROM upstream_unsupported_expr WHERE b IN ('\x01'::bytea, '\x03'::bytea) OR j = 10$$,
  'Total Files Read: \d+');
-- A conjunct that cannot be checked drops out; the other conjunct still prunes.
SELECT i FROM upstream_unsupported_expr WHERE (i = 1 AND b = '\x01'::bytea) OR j = 30;
SELECT upstream_unsupported_expr_plan(
  $$SELECT i FROM upstream_unsupported_expr WHERE (i = 1 AND b = '\x01'::bytea) OR j = 30$$,
  'Total Files Read: \d+');
SELECT count(*) FROM upstream_unsupported_expr WHERE (i = 1 AND i = 2) OR (j = 1 AND j = 2);
SELECT upstream_unsupported_expr_plan(
  'SELECT count(*) FROM upstream_unsupported_expr WHERE (i = 1 AND i = 2) OR (j = 1 AND j = 2)',
  'Total Files Read: \d+|Empty Result');
DROP FUNCTION upstream_unsupported_expr_plan;
DROP TABLE upstream_unsupported_expr;
