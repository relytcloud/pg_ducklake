-- Upstream: test/sql/stats/complex_filter_pushdown.test
-- Disjunctions spanning several columns prune files by their stats.
CALL ducklake.set_option('data_inlining_row_limit', 0);
-- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
CREATE FUNCTION upstream_complex_pushdown_plan(q text, pat text) RETURNS text LANGUAGE plpgsql AS $$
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
CREATE TABLE upstream_complex_pushdown (id integer, category integer) USING ducklake;
INSERT INTO upstream_complex_pushdown SELECT i, 1 FROM generate_series(1, 100) AS g(i);
INSERT INTO upstream_complex_pushdown SELECT i, 2 FROM generate_series(101, 200) AS g(i);
INSERT INTO upstream_complex_pushdown SELECT i, 3 FROM generate_series(201, 300) AS g(i);
SELECT count(*) FROM upstream_complex_pushdown WHERE id = 50 OR category = 3;
SELECT upstream_complex_pushdown_plan(
  'SELECT count(*) FROM upstream_complex_pushdown WHERE id = 50 OR category = 3',
  'Total Files Read: \d+');
SELECT count(*) FROM upstream_complex_pushdown
WHERE (id <= 100 AND category = 3) OR (id >= 201 AND category = 1);
SELECT upstream_complex_pushdown_plan(
  'SELECT count(*) FROM upstream_complex_pushdown WHERE (id <= 100 AND category = 3) OR (id >= 201 AND category = 1)',
  'Total Files Read: \d+');
SELECT count(*) FROM upstream_complex_pushdown WHERE id = 50 OR (category = 2 AND category = 3);
SELECT upstream_complex_pushdown_plan(
  'SELECT count(*) FROM upstream_complex_pushdown WHERE id = 50 OR (category = 2 AND category = 3)',
  'Total Files Read: \d+');
SELECT count(*) FROM upstream_complex_pushdown
WHERE (id < 50 OR category = 3) AND (id > 20 OR category = 2);
SELECT upstream_complex_pushdown_plan(
  'SELECT count(*) FROM upstream_complex_pushdown WHERE (id < 50 OR category = 3) AND (id > 20 OR category = 2)',
  'Total Files Read: \d+');
-- A null check still prunes inside a disjunction.
CREATE TABLE upstream_complex_pushdown_n (id integer, v integer) USING ducklake;
INSERT INTO upstream_complex_pushdown_n SELECT i, i FROM generate_series(1, 100) AS g(i);
INSERT INTO upstream_complex_pushdown_n SELECT i, NULL::integer FROM generate_series(101, 200) AS g(i);
INSERT INTO upstream_complex_pushdown_n SELECT i, i FROM generate_series(201, 300) AS g(i);
SELECT count(*) FROM upstream_complex_pushdown_n WHERE v IS NULL OR id = 250;
SELECT upstream_complex_pushdown_plan(
  'SELECT count(*) FROM upstream_complex_pushdown_n WHERE v IS NULL OR id = 250',
  'Total Files Read: \d+');
SELECT count(*) FROM upstream_complex_pushdown_n WHERE v IS NULL OR v > 250;
SELECT upstream_complex_pushdown_plan(
  'SELECT count(*) FROM upstream_complex_pushdown_n WHERE v IS NULL OR v > 250',
  'Total Files Read: \d+');
-- A branch that cannot be expressed prunes nothing.
SELECT count(*) FROM upstream_complex_pushdown WHERE id = 50 OR category::text LIKE '%9%';
SELECT upstream_complex_pushdown_plan(
  $$SELECT count(*) FROM upstream_complex_pushdown WHERE id = 50 OR category::text LIKE '%9%'$$,
  'Total Files Read: \d+');
-- The pushed-down disjunction survives a join that adds a dynamic filter.
CREATE TABLE upstream_complex_pushdown_probe (k integer) USING ducklake;
INSERT INTO upstream_complex_pushdown_probe VALUES (50), (250);
SELECT count(*) FROM upstream_complex_pushdown t JOIN upstream_complex_pushdown_probe p ON t.id = p.k
WHERE t.id = 50 OR t.category = 3;
-- Join children are rendered side by side, so pick the scan of the filtered table by its column.
CREATE FUNCTION upstream_complex_pushdown_files(tbl text, q text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE line text; pos integer; res text;
BEGIN
  FOR i IN 1..2 LOOP
    pos := 0;
    res := NULL;
    FOR line IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) ' || q LOOP
      IF pos = 0 THEN
        pos := strpos(line, 'Table: pgducklake.public.' || tbl || ' ');
      ELSIF res IS NULL THEN
        res := substring(substr(line, pos) from '^Total Files Read: \d+');
      END IF;
    END LOOP;
  END LOOP;
  RETURN res;
END $$;
SELECT upstream_complex_pushdown_files('upstream_complex_pushdown',
  'SELECT count(*) FROM upstream_complex_pushdown t JOIN upstream_complex_pushdown_probe p ON t.id = p.k WHERE t.id = 50 OR t.category = 3');
-- 64 leaves fit the budget, so the unsatisfiable tree prunes everything.
SELECT string_agg(format('(id <= %s AND category = 3)', i), ' OR ' ORDER BY i) AS low16
FROM generate_series(1, 16) AS g(i) \gset
SELECT string_agg(format('(id >= %s AND category = 1)', i), ' OR ' ORDER BY i) AS high16
FROM generate_series(201, 216) AS g(i) \gset
SELECT upstream_complex_pushdown_plan(
  'SELECT count(*) FROM upstream_complex_pushdown WHERE ' || :'low16' || ' OR ' || :'high16',
  'Total Files Read: \d+');
-- One leaf more drops the tree, leaving the per-column filters to prune.
SELECT count(*) FROM upstream_complex_pushdown
WHERE :low16 OR (id <= 17 AND category = 3) OR :high16;
SELECT upstream_complex_pushdown_plan(
  'SELECT count(*) FROM upstream_complex_pushdown WHERE ' || :'low16'
    || ' OR (id <= 17 AND category = 3) OR ' || :'high16',
  'Total Files Read: \d+');
DROP FUNCTION upstream_complex_pushdown_plan;
DROP FUNCTION upstream_complex_pushdown_files;
DROP TABLE upstream_complex_pushdown;
DROP TABLE upstream_complex_pushdown_n;
DROP TABLE upstream_complex_pushdown_probe;
