-- Upstream: test/sql/stats/nan_column_stats_missing_max.test
-- A real or double precision column with NaN and no stored max keeps its min.
CALL ducklake.set_option('data_inlining_row_limit', 0);
-- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
CREATE FUNCTION upstream_nan_missing_max_plan(q text, pat text) RETURNS text LANGUAGE plpgsql AS $$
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
CREATE TABLE upstream_nan_missing_max_f (x real) USING ducklake;
CREATE TABLE upstream_nan_missing_max_d (x double precision) USING ducklake;
INSERT INTO upstream_nan_missing_max_f VALUES (1), (2), ('NaN');
INSERT INTO upstream_nan_missing_max_d VALUES (1), (2), ('NaN');
UPDATE ducklake.ducklake_table_column_stats SET max_value = NULL
WHERE table_id IN (SELECT table_id FROM ducklake.ducklake_table
                   WHERE table_name IN ('upstream_nan_missing_max_f', 'upstream_nan_missing_max_d') AND end_snapshot IS NULL);
CALL ducklake.recycle_ddb();
SELECT * FROM ducklake.query($$
  SELECT t, (s.min)::DOUBLE AS min, s.has_null
  FROM ((SELECT 'f' AS t, stats(x) AS s FROM pgducklake.public.upstream_nan_missing_max_f LIMIT 1)
        UNION ALL (SELECT 'd', stats(x) FROM pgducklake.public.upstream_nan_missing_max_d LIMIT 1))
  ORDER BY t $$);
SELECT upstream_nan_missing_max_plan('SELECT count(*) FROM upstream_nan_missing_max_f WHERE x < 0', 'Empty Result');
SELECT upstream_nan_missing_max_plan('SELECT count(*) FROM upstream_nan_missing_max_d WHERE x < 0', 'Empty Result');
SELECT count(*) FILTER (WHERE x < 10), count(*) FILTER (WHERE x > 10) FROM upstream_nan_missing_max_f;
SELECT count(*) FILTER (WHERE x < 10), count(*) FILTER (WHERE x > 10) FROM upstream_nan_missing_max_d;
DROP FUNCTION upstream_nan_missing_max_plan;
DROP TABLE upstream_nan_missing_max_f;
DROP TABLE upstream_nan_missing_max_d;
