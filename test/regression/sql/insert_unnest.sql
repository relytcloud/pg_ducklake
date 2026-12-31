-- Test for INSERT ... UNNEST

CREATE TABLE insert_unnest (
    id INT
) USING ducklake;

INSERT INTO insert_unnest
SELECT * FROM UNNEST(ARRAY[1, 2, 3]);

SELECT * FROM insert_unnest ORDER BY id;

DROP TABLE insert_unnest;

CREATE TABLE insert_unnest (
    id INT,
    val TEXT
) USING ducklake;

-- Test 1: Multi-column UNNEST (zipping)
INSERT INTO insert_unnest
SELECT UNNEST(ARRAY[1, 2, 3]), UNNEST(ARRAY['a', 'b', 'c']);

SELECT * FROM insert_unnest ORDER BY id;

-- Test 2: Array Literal Handling
INSERT INTO insert_unnest
SELECT UNNEST(ARRAY[4, 5]), UNNEST(ARRAY['d', 'e']::text[]);

SELECT * FROM insert_unnest WHERE id > 3 ORDER BY id;

-- Clean up
DROP TABLE insert_unnest;

-- Test 3: Parameterized UNNEST into an inlined table

CREATE TABLE insert_unnest_bypass (
    id INT,
    val TEXT
) USING ducklake;

-- Enable data inlining for this table
CALL ducklake.set_option('data_inlining_row_limit', 1000);

-- First insert creates the inlined data table
INSERT INTO insert_unnest_bypass VALUES (0, 'init');
SELECT * FROM insert_unnest_bypass ORDER BY id;

-- Check if inlined data table exists
SELECT COUNT(*) > 0 AS has_inlined_data_table FROM pg_class c
JOIN pg_namespace n ON c.relnamespace = n.oid
WHERE n.nspname = 'ducklake' AND c.relname LIKE 'ducklake_inlined_data%'
AND c.relname NOT LIKE '%_tables';

-- Test 3a: Basic parameterized UNNEST
PREPARE insert_plan (int[], text[]) AS
INSERT INTO insert_unnest_bypass SELECT UNNEST($1), UNNEST($2);

EXECUTE insert_plan(ARRAY[1, 2, 3], ARRAY['a', 'b', 'c']);

SELECT * FROM insert_unnest_bypass ORDER BY id;

-- Reordered target columns must preserve the INSERT mapping.
CREATE TABLE insert_unnest_reordered (a int, b int) USING ducklake;
INSERT INTO insert_unnest_reordered VALUES (0, 0);
PREPARE insert_reordered (int[], int[]) AS
INSERT INTO insert_unnest_reordered (b, a) SELECT UNNEST($1), UNNEST($2);
EXECUTE insert_reordered(ARRAY[10, 20], ARRAY[1, 2]);
SELECT * FROM insert_unnest_reordered ORDER BY a;
DEALLOCATE insert_reordered;
DROP TABLE insert_unnest_reordered;

-- Temporal UNNEST serialization must not depend on or alter DateStyle.
CREATE TABLE insert_unnest_temporal (d date, ts timestamp) USING ducklake;
INSERT INTO insert_unnest_temporal VALUES (DATE '2020-01-01', TIMESTAMP '2020-01-01');
PREPARE insert_temporal (date[], timestamp[]) AS
INSERT INTO insert_unnest_temporal SELECT UNNEST($1), UNNEST($2);
SET DateStyle = 'SQL, DMY';
EXECUTE insert_temporal(ARRAY[DATE '2030-12-31'], ARRAY[TIMESTAMP '2030-12-31 23:59:58']);
SHOW DateStyle;
RESET DateStyle;
SELECT extract(year FROM d) AS year, extract(second FROM ts) AS second
FROM insert_unnest_temporal ORDER BY d;
DEALLOCATE insert_temporal;
DROP TABLE insert_unnest_temporal;

-- Source clauses around the UNNEST are honoured, and a user function named
-- unnest is not mistaken for the built-in one.
CREATE TABLE insert_unnest_matcher (id int) USING ducklake;

PREPARE unnest_where (int[]) AS
INSERT INTO insert_unnest_matcher SELECT unnest($1) WHERE false;
EXECUTE unnest_where(ARRAY[1, 2]);

PREPARE unnest_from (int[]) AS
INSERT INTO insert_unnest_matcher SELECT unnest($1) FROM generate_series(1, 2);
EXECUTE unnest_from(ARRAY[1, 2]);

PREPARE unnest_limit (int[]) AS
INSERT INTO insert_unnest_matcher SELECT unnest($1) LIMIT 1;
EXECUTE unnest_limit(ARRAY[1, 2]);

PREPARE unnest_offset (int[]) AS
INSERT INTO insert_unnest_matcher SELECT unnest($1) OFFSET 1;
EXECUTE unnest_offset(ARRAY[1, 2]);

PREPARE unnest_distinct (int[]) AS
INSERT INTO insert_unnest_matcher SELECT DISTINCT unnest($1);
EXECUTE unnest_distinct(ARRAY[1, 1]);

PREPARE unnest_group (int[]) AS
INSERT INTO insert_unnest_matcher SELECT unnest($1) GROUP BY ();
EXECUTE unnest_group(ARRAY[1, 2]);

PREPARE unnest_having (int[]) AS
INSERT INTO insert_unnest_matcher SELECT unnest($1) HAVING false;
EXECUTE unnest_having(ARRAY[1, 2]);

PREPARE unnest_window (int[]) AS
INSERT INTO insert_unnest_matcher SELECT unnest($1) ORDER BY row_number() OVER ();
EXECUTE unnest_window(ARRAY[1, 2]);

PREPARE unnest_setop (int[]) AS
INSERT INTO insert_unnest_matcher
SELECT unnest($1) UNION ALL SELECT unnest($1);
EXECUTE unnest_setop(ARRAY[1, 2]);

PREPARE unnest_cte (int[]) AS
WITH source_cte AS (SELECT 1)
INSERT INTO insert_unnest_matcher SELECT unnest($1);
EXECUTE unnest_cte(ARRAY[1, 2]);

CREATE SCHEMA unnest_matcher_user;
CREATE TABLE unnest_matcher_user.calls (call_count int);
CREATE FUNCTION unnest_matcher_user.unnest(int[]) RETURNS SETOF int
LANGUAGE plpgsql VOLATILE AS $$
BEGIN
  INSERT INTO unnest_matcher_user.calls VALUES (1);
  RETURN QUERY SELECT value FROM pg_catalog.unnest($1) AS value;
END
$$;
PREPARE unnest_user (int[]) AS
INSERT INTO insert_unnest_matcher SELECT unnest_matcher_user.unnest($1);
EXECUTE unnest_user(ARRAY[1, 2]);

SELECT count(*) AS inserted_rows FROM insert_unnest_matcher;
SELECT count(*) AS user_function_calls FROM unnest_matcher_user.calls;

DEALLOCATE unnest_where;
DEALLOCATE unnest_from;
DEALLOCATE unnest_limit;
DEALLOCATE unnest_offset;
DEALLOCATE unnest_distinct;
DEALLOCATE unnest_group;
DEALLOCATE unnest_having;
DEALLOCATE unnest_window;
DEALLOCATE unnest_setop;
DEALLOCATE unnest_cte;
DEALLOCATE unnest_user;
DROP SCHEMA unnest_matcher_user CASCADE;
DROP TABLE insert_unnest_matcher;

-- Test 3b: Verify EXPLAIN shows custom scan
EXPLAIN EXECUTE insert_plan(ARRAY[10, 20], ARRAY['x', 'y']);

-- Test 3c: Execute the previous plan
EXECUTE insert_plan(ARRAY[10, 20], ARRAY['x', 'y']);

SELECT * FROM insert_unnest_bypass ORDER BY id;

-- Test 3d: The cached plan runs in an explicit transaction.
EXECUTE insert_plan(ARRAY[100, 200], ARRAY['p', 'q']);
BEGIN;
EXECUTE insert_plan(ARRAY[300, 400], ARRAY['r', 's']);
ROLLBACK;
BEGIN;
EXECUTE insert_plan(ARRAY[500], ARRAY['t', 'u']);
COMMIT;
SELECT * FROM insert_unnest_bypass WHERE id >= 100 OR id IS NULL ORDER BY id;

-- Test 3e: Large batch
PREPARE insert_large (int[]) AS
INSERT INTO insert_unnest_bypass SELECT UNNEST($1), 'batch';

-- Execute with 100 rows
EXECUTE insert_large((SELECT array_agg(i) FROM generate_series(1000, 1099) i));
SELECT COUNT(*) FROM insert_unnest_bypass WHERE val = 'batch';

-- Parameter values and SRF cardinality are bound at execution so generic plans
-- preserve target-list lockstep semantics. Empty/NULL-only input does not
-- publish a snapshot, and shorter inputs are NULL-padded to the longest input.
CREATE TABLE insert_unnest_generic (id int, val text) USING ducklake;

SET plan_cache_mode = force_generic_plan;
PREPARE insert_force_generic (int[], text[]) AS
INSERT INTO insert_unnest_generic SELECT UNNEST($1), UNNEST($2);
SELECT max(snapshot_id) AS snapshot_before_empty
FROM ducklake.ducklake_snapshot \gset
EXECUTE insert_force_generic(ARRAY[]::int[], ARRAY[]::text[]);
EXECUTE insert_force_generic(NULL::int[], NULL::text[]);
SELECT max(snapshot_id) = :snapshot_before_empty AS no_empty_snapshot
FROM ducklake.ducklake_snapshot;
EXECUTE insert_force_generic(ARRAY[1, 2, 3], ARRAY['a']);
EXECUTE insert_force_generic(ARRAY[]::int[], ARRAY['x', 'y']);
EXECUTE insert_force_generic(NULL::int[], ARRAY['z']);
SELECT count(*) AS force_rows,
       count(*) FILTER (WHERE id IS NULL) AS padded_ids,
       count(*) FILTER (WHERE val IS NULL) AS padded_vals
FROM insert_unnest_generic;
SELECT generic_plans, custom_plans
FROM pg_prepared_statements WHERE name = 'insert_force_generic';
DEALLOCATE insert_force_generic;

SET plan_cache_mode = auto;
PREPARE insert_auto_generic (int[], text[]) AS
INSERT INTO insert_unnest_generic SELECT UNNEST($1), UNNEST($2);
EXECUTE insert_auto_generic(ARRAY[10], ARRAY['ten']);
EXECUTE insert_auto_generic(ARRAY[20, 21], ARRAY['twenty']);
EXECUTE insert_auto_generic(ARRAY[]::int[], ARRAY['thirty']);
EXECUTE insert_auto_generic(NULL::int[], ARRAY['forty', 'forty-one']);
EXECUTE insert_auto_generic(ARRAY[50], NULL::text[]);
EXECUTE insert_auto_generic(ARRAY[60, 61, 62], ARRAY['sixty', 'sixty-one']);
SELECT max(snapshot_id) AS snapshot_before_auto_empty
FROM ducklake.ducklake_snapshot \gset
EXECUTE insert_auto_generic(ARRAY[]::int[], ARRAY[]::text[]);
SELECT max(snapshot_id) = :snapshot_before_auto_empty AS no_auto_empty_snapshot
FROM ducklake.ducklake_snapshot;
SELECT generic_plans > 0 AS selected_generic, custom_plans
FROM pg_prepared_statements WHERE name = 'insert_auto_generic';
SELECT count(*) AS all_rows,
       count(*) FILTER (WHERE id IS NULL) AS padded_ids,
       count(*) FILTER (WHERE val IS NULL) AS padded_vals
FROM insert_unnest_generic;
DEALLOCATE insert_auto_generic;
RESET plan_cache_mode;
DROP TABLE insert_unnest_generic;

-- Clean up
DROP TABLE insert_unnest_bypass;

-- Generic plans, inside and outside of a transaction block.
CREATE TABLE unnest_worker (id int, val text) USING ducklake;
SET plan_cache_mode = force_generic_plan;
PREPARE unnest_worker_generic (int[], text[]) AS
INSERT INTO unnest_worker (val, id) SELECT UNNEST($2), UNNEST($1);
EXECUTE unnest_worker_generic(ARRAY[1, 2], ARRAY['a', 'b', 'c']);
BEGIN;
EXECUTE unnest_worker_generic(ARRAY[10, 11], ARRAY['committed']);
SELECT count(*) FROM unnest_worker;
COMMIT;
BEGIN;
EXECUTE unnest_worker_generic(ARRAY[20, 21], ARRAY['rolled back']);
SELECT count(*) FROM unnest_worker;
ROLLBACK;
BEGIN ISOLATION LEVEL REPEATABLE READ;
EXECUTE unnest_worker_generic(ARRAY[30], ARRAY['repeatable read']);
COMMIT;
SELECT generic_plans, custom_plans FROM pg_prepared_statements WHERE name = 'unnest_worker_generic';
DEALLOCATE unnest_worker_generic;
RESET plan_cache_mode;
SELECT * FROM unnest_worker ORDER BY id, val;

-- Element types. A numeric array has values of different scales; DateStyle does not matter.
CREATE TABLE unnest_worker_types (
    i2 smallint, i8 bigint, f8 float8, n numeric(30, 10), b bool, d date, ts timestamp, tz timestamptz, u uuid,
    bin bytea, vc varchar(10), iv interval
) USING ducklake;
PREPARE unnest_worker_types_ins (smallint[], bigint[], float8[], numeric[], bool[], date[], timestamp[],
    timestamptz[], uuid[], bytea[], varchar[], interval[]) AS
INSERT INTO unnest_worker_types
SELECT unnest($1), unnest($2), unnest($3), unnest($4), unnest($5), unnest($6), unnest($7), unnest($8), unnest($9),
       unnest($10), unnest($11), unnest($12);
SET DateStyle = 'SQL, DMY';
SET TimeZone = 'UTC';
EXECUTE unnest_worker_types_ins(
    ARRAY[1, 2], ARRAY[9223372036854775807, NULL], ARRAY[1.5, 2.25],
    ARRAY[12345678901234567890.0123456789, 0.5], ARRAY[true, false],
    ARRAY[DATE '2030-12-31', DATE '2031-01-01'], ARRAY[TIMESTAMP '2030-12-31 23:59:58.123456'],
    ARRAY[TIMESTAMPTZ '2030-12-31 23:59:58+08'], ARRAY['a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid],
    ARRAY['\xdeadbeef'::bytea, ''::bytea], ARRAY['abc'], ARRAY[INTERVAL '1 day 2 hours']);
RESET DateStyle;
\x
SELECT * FROM unnest_worker_types ORDER BY i2;
\x
RESET TimeZone;
DEALLOCATE unnest_worker_types_ins;
DROP TABLE unnest_worker_types;

-- UNNEST in FROM has no result type until its parameter is bound. An INSERT needs none.
TRUNCATE unnest_worker;
PREPARE unnest_worker_from (int[]) AS
INSERT INTO unnest_worker (id) SELECT * FROM unnest($1);
EXECUTE unnest_worker_from(ARRAY[1, 2]);
SELECT * FROM unnest_worker ORDER BY id;
PREPARE unnest_worker_from_select (int[]) AS
SELECT u FROM unnest($1) u, unnest_worker;
EXECUTE unnest_worker_from_select(ARRAY[1, 2]);
DEALLOCATE unnest_worker_from;
DEALLOCATE unnest_worker_from_select;

-- PostgreSQL flattens a multidimensional array; a DuckDB list cannot stand in for it.
PREPARE unnest_worker_2d (int[]) AS
INSERT INTO unnest_worker (id) SELECT UNNEST($1);
EXECUTE unnest_worker_2d(ARRAY[[1, 2], [3, 4]]);
DEALLOCATE unnest_worker_2d;

DROP TABLE unnest_worker;
