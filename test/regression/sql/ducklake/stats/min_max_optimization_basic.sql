-- Upstream: test/sql/stats/min_max_optimization_basic.test
-- MIN/MAX are answered from catalog metadata when the stats are exact.
CALL ducklake.set_option('data_inlining_row_limit', 10);
-- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
CREATE FUNCTION upstream_min_max_basic_plan(q text, pat text) RETURNS text LANGUAGE plpgsql AS $$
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
CREATE TABLE upstream_min_max_basic (i integer) USING ducklake;
INSERT INTO upstream_min_max_basic SELECT i FROM generate_series(1, 1000) AS g(i);
SELECT min(i), max(i), count(*) FROM upstream_min_max_basic;
SELECT upstream_min_max_basic_plan(
  'SELECT min(i), max(i), count(*) FROM upstream_min_max_basic', 'Table Scan') IS NULL AS folded;
SELECT upstream_min_max_basic_plan('SELECT min(i) FROM upstream_min_max_basic', 'Table Scan') IS NULL AS folded;
SELECT upstream_min_max_basic_plan('SELECT max(i) FROM upstream_min_max_basic', 'Table Scan') IS NULL AS folded;
INSERT INTO upstream_min_max_basic VALUES (-50), (5000);
SELECT min(i), max(i), count(*) FROM upstream_min_max_basic;
SELECT upstream_min_max_basic_plan(
  'SELECT min(i), max(i) FROM upstream_min_max_basic', 'Table Scan') IS NULL AS folded;
-- String MIN/MAX must be correct whether or not it folds.
CREATE TABLE upstream_min_max_basic_strings (v text) USING ducklake;
INSERT INTO upstream_min_max_basic_strings VALUES ('banana'), ('apple'), ('cherry'), ('date');
SELECT min(v), max(v) FROM upstream_min_max_basic_strings;
-- Filtered MIN/MAX falls back to scanning but stays correct.
SELECT min(i) FROM upstream_min_max_basic WHERE i >= -50;
SELECT min(i) FROM upstream_min_max_basic WHERE i > 50;
SELECT upstream_min_max_basic_plan(
  'SELECT min(i) FROM upstream_min_max_basic WHERE i > 50', 'Table Scan') IS NULL AS folded;
SELECT min(i) FROM upstream_min_max_basic WHERE i > 100000;
CREATE TABLE upstream_min_max_basic_nulls (n integer) USING ducklake;
INSERT INTO upstream_min_max_basic_nulls VALUES (NULL), (NULL), (NULL);
SELECT min(n), max(n) FROM upstream_min_max_basic_nulls;
CREATE TABLE upstream_min_max_basic_doubles (d double precision) USING ducklake;
INSERT INTO upstream_min_max_basic_doubles VALUES (1.5), (-3.25), (2.0), (100.125);
SELECT min(d), max(d) FROM upstream_min_max_basic_doubles;
DROP FUNCTION upstream_min_max_basic_plan;
DROP TABLE upstream_min_max_basic;
DROP TABLE upstream_min_max_basic_strings;
DROP TABLE upstream_min_max_basic_nulls;
DROP TABLE upstream_min_max_basic_doubles;
CALL ducklake.set_option('data_inlining_row_limit', 0);
