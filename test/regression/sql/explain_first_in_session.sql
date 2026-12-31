-- The first EXPLAIN of a session already has the options it was given.
CREATE TABLE efs (a int) USING ducklake;
INSERT INTO efs VALUES (1), (2), (3);

\c

-- Timings appear in the DuckDB plan of EXPLAIN ANALYZE only.
CREATE FUNCTION efs_plan_matches(query text, pattern text) RETURNS boolean
LANGUAGE plpgsql AS $$
DECLARE
  line text;
  plan text := '';
BEGIN
  FOR line IN EXECUTE query LOOP
    plan := plan || line || E'\n';
  END LOOP;
  RETURN plan ~ pattern;
END
$$;

SELECT efs_plan_matches('EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT count(*) FROM efs',
                        'Total Time') AS analyzed;

\c
SELECT efs_plan_matches('EXPLAIN (COSTS OFF) SELECT count(*) FROM efs', 'Total Time') AS analyzed;

\c
SELECT efs_plan_matches('EXPLAIN (COSTS OFF, FORMAT JSON) SELECT count(*) FROM efs',
                        '"DuckDB Execution Plan": \[') AS json_plan;

\c
PREPARE efs_count AS SELECT count(*) FROM efs WHERE a > $1;
SELECT efs_plan_matches('EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) EXECUTE efs_count(1)',
                        'Total Time') AS analyzed;

-- EXPLAIN ANALYZE of an INSERT into a PostgreSQL table would insert nothing.
\c
CREATE TABLE efs_heap (a int);
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) INSERT INTO efs_heap SELECT a FROM efs;
SELECT efs_plan_matches('EXPLAIN (COSTS OFF) INSERT INTO efs_heap SELECT a FROM efs',
                        'Insert on efs_heap') AS explained;
SELECT count(*) FROM efs_heap;

-- A query that a function runs during EXPLAIN ANALYZE is not the explained one.
CREATE FUNCTION efs_count() RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
  n bigint;
BEGIN
  SELECT count(*) INTO n FROM efs;
  RAISE NOTICE 'counted % rows', n;
  RETURN n;
END
$$;
SELECT efs_plan_matches('EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT efs_count()',
                        'Result') AS explained;

DROP FUNCTION efs_plan_matches(text, text);
DROP FUNCTION efs_count();
DROP TABLE efs, efs_heap;
