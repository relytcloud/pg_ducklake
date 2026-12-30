-- Upstream: test/sql/stats/or_filter_unexpressible_branches.test
-- Disjunctions with branches that cannot be checked against column stats still return the right rows.
CALL ducklake.set_option('data_inlining_row_limit', 0);
-- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
CREATE FUNCTION upstream_or_unexpressible_plan(q text, pat text) RETURNS text LANGUAGE plpgsql AS $$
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
CREATE TABLE upstream_or_unexpressible (i integer, j integer) USING ducklake;
INSERT INTO upstream_or_unexpressible SELECT i, i % 10 FROM generate_series(1, 100) AS g(i);
INSERT INTO upstream_or_unexpressible SELECT i, i % 10 FROM generate_series(101, 200) AS g(i);
INSERT INTO upstream_or_unexpressible SELECT i, i % 10 FROM generate_series(201, 300) AS g(i);
-- A branch on the row id has no column stats.
SELECT i, j FROM upstream_or_unexpressible WHERE ducklake.rowid() = 4 OR i = 250 ORDER BY i;
SELECT upstream_or_unexpressible_plan(
  'SELECT i, j FROM upstream_or_unexpressible WHERE ducklake.rowid() = 4 OR i = 250',
  'Total Files Read: \d+');
-- A conjunct spanning two columns is left out; the other conjunct still prunes.
SELECT i, j FROM upstream_or_unexpressible WHERE (i + j = 108 AND i <= 100) OR i = 250 ORDER BY i;
SELECT upstream_or_unexpressible_plan(
  'SELECT i, j FROM upstream_or_unexpressible WHERE (i + j = 108 AND i <= 100) OR i = 250',
  'Total Files Read: \d+');
-- A conjunction holding a disjunction that matches nothing drops out.
SELECT i, j FROM upstream_or_unexpressible
WHERE (((i = 1 AND i = 2) OR (i = 3 AND i = 4)) AND i + j = 5) OR i = 250 ORDER BY i;
SELECT upstream_or_unexpressible_plan(
  'SELECT i, j FROM upstream_or_unexpressible WHERE (((i = 1 AND i = 2) OR (i = 3 AND i = 4)) AND i + j = 5) OR i = 250',
  'Total Files Read: \d+');
-- A conjunction of uncheckable branches prunes nothing.
SELECT i, j FROM upstream_or_unexpressible
WHERE (i::text LIKE '%99' AND j::text LIKE '%9') OR i = 250 ORDER BY i;
SELECT upstream_or_unexpressible_plan(
  $$SELECT i, j FROM upstream_or_unexpressible WHERE (i::text LIKE '%99' AND j::text LIKE '%9') OR i = 250$$,
  'Total Files Read: \d+');
-- Past the node budget the disjunction is not pushed.
SELECT string_agg(format('i = %s', n), ' OR ' ORDER BY n) AS many_or
FROM generate_series(1, 70) AS g(n) \gset
SELECT i, j FROM upstream_or_unexpressible
WHERE ((:many_or) AND i + j = 10 AND j = 5) OR i = 250 ORDER BY i;
DROP FUNCTION upstream_or_unexpressible_plan;
DROP TABLE upstream_or_unexpressible;
