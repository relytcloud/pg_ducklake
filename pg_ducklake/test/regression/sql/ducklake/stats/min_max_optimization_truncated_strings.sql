-- Upstream: test/sql/stats/min_max_optimization_truncated_strings.test
-- String MIN/MAX must not be answered from truncated metadata bounds.
CALL ducklake.set_option('data_inlining_row_limit', 10);
-- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
CREATE FUNCTION upstream_min_max_trunc_plan(q text, pat text) RETURNS text LANGUAGE plpgsql AS $$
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
CREATE TABLE upstream_min_max_trunc (i integer, v text) USING ducklake;
INSERT INTO upstream_min_max_trunc SELECT i, repeat('a', 300) || 'z' FROM generate_series(0, 19) AS g(i);
SELECT length(min(v)), length(max(v)) FROM upstream_min_max_trunc;
SELECT min(v) = repeat('a', 300) || 'z' AS exact_min FROM upstream_min_max_trunc;
SELECT length(s.min_value), length(s.max_value)
FROM ducklake.ducklake_table_column_stats s
JOIN ducklake.ducklake_table t USING (table_id)
JOIN ducklake.ducklake_column c USING (table_id, column_id)
WHERE t.table_name = 'upstream_min_max_trunc' AND t.end_snapshot IS NULL
  AND c.column_name = 'v' AND c.end_snapshot IS NULL;
SELECT upstream_min_max_trunc_plan(
  'SELECT min(v), max(v) FROM upstream_min_max_trunc', 'Table Scan') IS NULL AS folded;
SELECT upstream_min_max_trunc_plan(
  'SELECT min(i), max(i) FROM upstream_min_max_trunc', 'Table Scan') IS NULL AS folded;
INSERT INTO upstream_min_max_trunc VALUES (100, 'b');
SELECT length(min(v)), max(v) FROM upstream_min_max_trunc;
SELECT count(*) FROM upstream_min_max_trunc WHERE v = repeat('a', 300) || 'z';
SELECT count(*) FROM upstream_min_max_trunc WHERE v > repeat('a', 300);
DROP FUNCTION upstream_min_max_trunc_plan;
DROP TABLE upstream_min_max_trunc;
CALL ducklake.set_option('data_inlining_row_limit', 0);
