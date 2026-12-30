-- Upstream: test/sql/stats/min_max_optimization_time_travel.test
-- MIN/MAX with time travel and transaction-local changes fall back to scanning and stay correct.
CALL ducklake.set_option('data_inlining_row_limit', 10);
-- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
CREATE FUNCTION upstream_min_max_travel_plan(q text, pat text) RETURNS text LANGUAGE plpgsql AS $$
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
CREATE TABLE upstream_min_max_travel (i integer) USING ducklake;
INSERT INTO upstream_min_max_travel SELECT i FROM generate_series(1, 100) AS g(i);
SELECT max(snapshot_id) AS min_max_travel_v FROM ducklake.ducklake_snapshot \gset
INSERT INTO upstream_min_max_travel SELECT i FROM generate_series(101, 200) AS g(i);
SELECT min(i), max(i) FROM upstream_min_max_travel;
SELECT min(r['i']::integer), max(r['i']::integer)
FROM ducklake.time_travel('upstream_min_max_travel'::regclass, :min_max_travel_v) AS r;
SELECT upstream_min_max_travel_plan(
  format($$SELECT max(r['i']::integer) FROM ducklake.time_travel('upstream_min_max_travel'::regclass, %s::bigint) AS r$$,
         :min_max_travel_v),
  'Table Scan') IS NULL AS folded;
BEGIN;
INSERT INTO upstream_min_max_travel VALUES (-5), (9999);
SELECT min(i), max(i) FROM upstream_min_max_travel;
SELECT upstream_min_max_travel_plan(
  'SELECT min(i), max(i) FROM upstream_min_max_travel', 'Table Scan') IS NULL AS folded;
ROLLBACK;
SELECT min(i), max(i) FROM upstream_min_max_travel;
SELECT upstream_min_max_travel_plan(
  'SELECT min(i), max(i) FROM upstream_min_max_travel', 'Table Scan') IS NULL AS folded;
BEGIN;
DELETE FROM upstream_min_max_travel WHERE i = 1;
SELECT min(i) FROM upstream_min_max_travel;
ROLLBACK;
SELECT min(i) FROM upstream_min_max_travel;
DROP FUNCTION upstream_min_max_travel_plan;
DROP TABLE upstream_min_max_travel;
CALL ducklake.set_option('data_inlining_row_limit', 0);
