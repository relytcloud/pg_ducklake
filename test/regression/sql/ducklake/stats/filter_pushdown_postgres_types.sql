-- Upstream: test/sql/stats/filter_pushdown_postgres_types.test
-- Skip: PostgreSQL has no TIMESTAMP_NS, TIME_NS, or TIMESTAMPTZ_NS types, so the nanosecond cases are omitted.
-- Time, infinite date, and UUID stats prune files.
CALL ducklake.set_option('data_inlining_row_limit', 0);
-- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
CREATE FUNCTION upstream_filter_pg_types_plan(q text, pat text) RETURNS text LANGUAGE plpgsql AS $$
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
CREATE TABLE upstream_filter_pg_types_time (id integer, v time) USING ducklake;
INSERT INTO upstream_filter_pg_types_time VALUES (1, '01:00:00');
INSERT INTO upstream_filter_pg_types_time VALUES (2, '12:00:00');
INSERT INTO upstream_filter_pg_types_time VALUES (3, '24:00:00');
SELECT id FROM upstream_filter_pg_types_time WHERE v > '18:00:00' ORDER BY id;
SELECT upstream_filter_pg_types_plan(
  $$SELECT id FROM upstream_filter_pg_types_time WHERE v > '18:00:00'$$, 'Total Files Read: \d+');
CREATE TABLE upstream_filter_pg_types_date (id integer, v date) USING ducklake;
INSERT INTO upstream_filter_pg_types_date VALUES (1, '-infinity');
INSERT INTO upstream_filter_pg_types_date VALUES (2, '2024-01-01');
INSERT INTO upstream_filter_pg_types_date VALUES (3, 'infinity');
SELECT id FROM upstream_filter_pg_types_date WHERE v > '2024-03-01' ORDER BY id;
SELECT upstream_filter_pg_types_plan(
  $$SELECT id FROM upstream_filter_pg_types_date WHERE v > '2024-03-01'$$, 'Total Files Read: \d+');
CREATE TABLE upstream_filter_pg_types_uuid (id integer, v uuid) USING ducklake;
INSERT INTO upstream_filter_pg_types_uuid VALUES (1, '00000000-0000-0000-0000-000000000001');
INSERT INTO upstream_filter_pg_types_uuid VALUES (2, '7fffffff-ffff-ffff-ffff-ffffffffffff');
INSERT INTO upstream_filter_pg_types_uuid VALUES (3, 'ffffffff-ffff-ffff-ffff-ffffffffffff');
SELECT id FROM upstream_filter_pg_types_uuid WHERE v > '80000000-0000-0000-0000-000000000000' ORDER BY id;
SELECT upstream_filter_pg_types_plan(
  $$SELECT id FROM upstream_filter_pg_types_uuid WHERE v > '80000000-0000-0000-0000-000000000000'$$,
  'Total Files Read: \d+');
DROP FUNCTION upstream_filter_pg_types_plan;
DROP TABLE upstream_filter_pg_types_time;
DROP TABLE upstream_filter_pg_types_date;
DROP TABLE upstream_filter_pg_types_uuid;
