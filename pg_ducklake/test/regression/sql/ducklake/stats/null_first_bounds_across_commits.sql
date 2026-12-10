-- Upstream: test/sql/stats/null_first_bounds_across_commits.test
-- A column whose first commits hold only NULL values gets its table bounds from later commits.
CALL ducklake.set_option('data_inlining_row_limit', 0);
-- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
CREATE FUNCTION upstream_null_first_plan(q text, pat text) RETURNS text LANGUAGE plpgsql AS $$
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
CREATE FUNCTION upstream_null_first_bounds(tbl text) RETURNS TABLE (column_name text, min_value text, max_value text)
LANGUAGE sql AS $$
  SELECT c.column_name::text, s.min_value::text, s.max_value::text
  FROM ducklake.ducklake_table_column_stats s
  JOIN ducklake.ducklake_table t USING (table_id)
  JOIN ducklake.ducklake_column c USING (table_id, column_id)
  WHERE t.table_name = tbl AND t.end_snapshot IS NULL AND c.end_snapshot IS NULL
  ORDER BY c.column_id
$$;
CREATE PROCEDURE upstream_null_first_clear_bounds(VARIADIC tbls text[]) LANGUAGE sql AS $$
  UPDATE ducklake.ducklake_table_column_stats SET min_value = NULL, max_value = NULL
  WHERE table_id IN (SELECT table_id FROM ducklake.ducklake_table
                     WHERE table_name = ANY (tbls) AND end_snapshot IS NULL)
$$;
CREATE TABLE upstream_null_first_f (c real) USING ducklake;
INSERT INTO upstream_null_first_f VALUES (NULL);
INSERT INTO upstream_null_first_f VALUES (0.2);
INSERT INTO upstream_null_first_f VALUES (0.5);
SELECT s.contains_null, s.min_value, s.max_value
FROM ducklake.ducklake_table_column_stats s JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_null_first_f' AND t.end_snapshot IS NULL;
SELECT upstream_null_first_plan('SELECT * FROM upstream_null_first_f WHERE c > 10', 'Empty Result');
SELECT count(*) FROM upstream_null_first_f WHERE c > 0.3;
-- An inlined NULL row lets the next inlined value set the bounds, and the flush keeps them.
CREATE TABLE upstream_null_first_i (c real) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_null_first_i'::regclass);
INSERT INTO upstream_null_first_i VALUES (NULL);
INSERT INTO upstream_null_first_i VALUES (0.2);
SELECT * FROM ducklake.flush_inlined_data('upstream_null_first_i'::regclass);
SELECT min_value, max_value FROM upstream_null_first_bounds('upstream_null_first_i');
SELECT upstream_null_first_plan('SELECT * FROM upstream_null_first_i WHERE c > 10', 'Empty Result');
-- Unknown bounds of a column that holds values stay unknown, so no filter skips those values.
CREATE TABLE upstream_null_first_v (c real) USING ducklake;
INSERT INTO upstream_null_first_v VALUES (0.2);
CREATE TABLE upstream_null_first_w (c real) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_null_first_w'::regclass);
INSERT INTO upstream_null_first_w VALUES (0.2);
CALL upstream_null_first_clear_bounds('upstream_null_first_v', 'upstream_null_first_w');
INSERT INTO upstream_null_first_v VALUES (5);
INSERT INTO upstream_null_first_v SELECT 6 FROM generate_series(1, 20);
INSERT INTO upstream_null_first_w VALUES (5);
INSERT INTO upstream_null_first_w SELECT 6 FROM generate_series(1, 20);
SELECT min_value IS NULL AS no_min, max_value IS NULL AS no_max FROM upstream_null_first_bounds('upstream_null_first_v');
SELECT min_value IS NULL AS no_min, max_value IS NULL AS no_max FROM upstream_null_first_bounds('upstream_null_first_w');
SELECT count(*) FROM upstream_null_first_v WHERE c < 1;
SELECT count(*) FROM upstream_null_first_w WHERE c < 1;
-- A column added without a default reads as NULL in the older files.
CREATE TABLE upstream_null_first_a (i integer) USING ducklake;
INSERT INTO upstream_null_first_a VALUES (1);
ALTER TABLE upstream_null_first_a ADD COLUMN f integer;
INSERT INTO upstream_null_first_a VALUES (2, 5);
SELECT min_value, max_value FROM upstream_null_first_bounds('upstream_null_first_a') WHERE column_name = 'f';
SELECT upstream_null_first_plan('SELECT * FROM upstream_null_first_a WHERE f > 10', 'Empty Result');
-- With a default the older files read the default, so unknown bounds stay unknown.
CREATE TABLE upstream_null_first_d (i integer) USING ducklake;
INSERT INTO upstream_null_first_d VALUES (1);
ALTER TABLE upstream_null_first_d ADD COLUMN f integer DEFAULT 7;
CALL upstream_null_first_clear_bounds('upstream_null_first_d');
INSERT INTO upstream_null_first_d VALUES (2, 9);
SELECT min_value IS NULL AS no_min, max_value IS NULL AS no_max
FROM upstream_null_first_bounds('upstream_null_first_d') WHERE column_name = 'f';
SELECT count(*) FROM upstream_null_first_d WHERE f < 8;
-- A merged file holds the rows of its newest source file, even when its statistics of a column are missing.
CREATE TABLE upstream_null_first_m (i integer) USING ducklake;
INSERT INTO upstream_null_first_m VALUES (1);
ALTER TABLE upstream_null_first_m ADD COLUMN c integer;
INSERT INTO upstream_null_first_m VALUES (2, 100);
SELECT * FROM ducklake.merge_adjacent_files('upstream_null_first_m'::regclass);
DELETE FROM ducklake.ducklake_file_column_stats s USING ducklake.ducklake_table t, ducklake.ducklake_column c
WHERE t.table_name = 'upstream_null_first_m' AND t.end_snapshot IS NULL
  AND c.table_id = t.table_id AND c.column_name = 'c'
  AND s.table_id = t.table_id AND s.column_id = c.column_id;
CALL upstream_null_first_clear_bounds('upstream_null_first_m');
INSERT INTO upstream_null_first_m VALUES (3, 5);
SELECT count(*) FROM upstream_null_first_m WHERE c > 10;
-- Inlined rows written before a column without default read it as NULL.
CREATE TABLE upstream_null_first_inl_added (column_one integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_null_first_inl_added'::regclass);
INSERT INTO upstream_null_first_inl_added VALUES (1);
INSERT INTO upstream_null_first_inl_added VALUES (2);
ALTER TABLE upstream_null_first_inl_added ADD COLUMN column_two integer;
ALTER TABLE upstream_null_first_inl_added RENAME COLUMN column_two TO column_three;
INSERT INTO upstream_null_first_inl_added VALUES (3, 1);
INSERT INTO upstream_null_first_inl_added VALUES (4, 3);
SELECT min_value, max_value FROM upstream_null_first_bounds('upstream_null_first_inl_added')
WHERE column_name = 'column_three';
SELECT upstream_null_first_plan('SELECT * FROM upstream_null_first_inl_added WHERE column_three > 10', 'Empty Result');
-- Inlined values written under the old name of a renamed column keep unknown bounds unknown.
CREATE TABLE upstream_null_first_inl_renamed (c real) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_null_first_inl_renamed'::regclass);
INSERT INTO upstream_null_first_inl_renamed VALUES (0.2);
ALTER TABLE upstream_null_first_inl_renamed RENAME COLUMN c TO d;
CALL upstream_null_first_clear_bounds('upstream_null_first_inl_renamed');
INSERT INTO upstream_null_first_inl_renamed VALUES (5);
SELECT min_value IS NULL AS no_min, max_value IS NULL AS no_max
FROM upstream_null_first_bounds('upstream_null_first_inl_renamed');
SELECT count(*) FROM upstream_null_first_inl_renamed WHERE d < 1;
-- The schema of an inlined data table stays known once the snapshots of its schema version are expired.
CREATE TABLE upstream_null_first_exp_null (a integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_null_first_exp_null'::regclass);
INSERT INTO upstream_null_first_exp_null VALUES (1);
ALTER TABLE upstream_null_first_exp_null ADD COLUMN b integer;
INSERT INTO upstream_null_first_exp_null VALUES (2, NULL);
CREATE TABLE upstream_null_first_later_null (i integer) USING ducklake;
CREATE TABLE upstream_null_first_exp_value (a integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_null_first_exp_value'::regclass);
INSERT INTO upstream_null_first_exp_value VALUES (1);
ALTER TABLE upstream_null_first_exp_value ADD COLUMN b integer;
INSERT INTO upstream_null_first_exp_value VALUES (2, 100);
CREATE TABLE upstream_null_first_later_value (i integer) USING ducklake;
SELECT string_agg(s.snapshot_id::text, ', ' ORDER BY s.snapshot_id) AS null_first_versions
FROM ducklake.ducklake_snapshot s
WHERE s.schema_version IN (
  SELECT max(i.schema_version)
  FROM ducklake.ducklake_inlined_data_tables i JOIN ducklake.ducklake_table t USING (table_id)
  WHERE t.table_name IN ('upstream_null_first_exp_null', 'upstream_null_first_exp_value') AND t.end_snapshot IS NULL
  GROUP BY i.table_id) \gset
\set null_first_expire 'SELECT count(*) > 0 AS expired FROM ducklake_expire_snapshots(''pgducklake'', versions => [' :null_first_versions '])'
SELECT * FROM ducklake.query(:'null_first_expire');
CALL upstream_null_first_clear_bounds('upstream_null_first_exp_null', 'upstream_null_first_exp_value');
CALL ducklake.recycle_ddb();
INSERT INTO upstream_null_first_exp_null VALUES (3, 5);
INSERT INTO upstream_null_first_exp_value VALUES (3, 5);
SELECT upstream_null_first_plan('SELECT * FROM upstream_null_first_exp_null WHERE b > 10', 'Empty Result');
SELECT (SELECT count(*) FROM upstream_null_first_exp_null WHERE b > 10) AS null_first,
       (SELECT count(*) FROM upstream_null_first_exp_value WHERE b > 10) AS value_first;
-- Of two columns with unknown bounds only the one without values gets the new bounds.
CREATE TABLE upstream_null_first_mc (a integer, b integer) USING ducklake;
CREATE TABLE upstream_null_first_mc_inl (a integer, b integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_null_first_mc_inl'::regclass);
INSERT INTO upstream_null_first_mc VALUES (5, NULL), (NULL, NULL);
INSERT INTO upstream_null_first_mc_inl VALUES (5, NULL), (NULL, NULL);
CALL upstream_null_first_clear_bounds('upstream_null_first_mc', 'upstream_null_first_mc_inl');
INSERT INTO upstream_null_first_mc VALUES (1, 2);
INSERT INTO upstream_null_first_mc_inl VALUES (1, 2);
SELECT * FROM upstream_null_first_bounds('upstream_null_first_mc');
SELECT * FROM upstream_null_first_bounds('upstream_null_first_mc_inl');
SELECT count(*) FROM upstream_null_first_mc WHERE a > 3;
SELECT count(*) FROM upstream_null_first_mc_inl WHERE a > 3;
-- The inlined data tables of many schema versions are checked in batches.
CREATE TABLE upstream_null_first_many (a integer, b integer) USING ducklake;
CREATE TABLE upstream_null_first_many_value (a integer, b integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_null_first_many'::regclass);
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_null_first_many_value'::regclass);
INSERT INTO upstream_null_first_many VALUES (1, NULL);
INSERT INTO upstream_null_first_many_value VALUES (1, NULL);
SELECT format('ALTER TABLE %I ADD COLUMN c%s integer', tbl, i)
FROM unnest(ARRAY['upstream_null_first_many', 'upstream_null_first_many_value']) AS t(tbl),
     generate_series(0, 16) AS g(i)
ORDER BY tbl, i \gexec
INSERT INTO upstream_null_first_many_value (a, b) VALUES (2, 100);
CALL upstream_null_first_clear_bounds('upstream_null_first_many_value');
INSERT INTO upstream_null_first_many (a, b) VALUES (3, 5);
INSERT INTO upstream_null_first_many_value (a, b) VALUES (3, 5);
SELECT upstream_null_first_plan('SELECT * FROM upstream_null_first_many WHERE b > 10', 'Empty Result');
SELECT (SELECT count(*) FROM upstream_null_first_many WHERE b > 10) AS null_first,
       (SELECT count(*) FROM upstream_null_first_many_value WHERE b > 10) AS value_first;
-- Rows deleted by a commit can leave a column found with values without them.
CREATE TABLE upstream_null_first_updated (c integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_null_first_updated'::regclass);
INSERT INTO upstream_null_first_updated VALUES (100), (NULL);
CALL upstream_null_first_clear_bounds('upstream_null_first_updated');
INSERT INTO upstream_null_first_updated VALUES (5);
UPDATE upstream_null_first_updated SET c = NULL;
INSERT INTO upstream_null_first_updated VALUES (7);
SELECT upstream_null_first_plan('SELECT * FROM upstream_null_first_updated WHERE c > 10', 'Empty Result');
SELECT count(*) FROM upstream_null_first_updated WHERE c > 10;
-- The values of dropped files do not keep new values from setting the bounds.
CREATE TABLE upstream_null_first_reloaded (c integer) USING ducklake;
INSERT INTO upstream_null_first_reloaded VALUES (100);
DELETE FROM upstream_null_first_reloaded;
INSERT INTO upstream_null_first_reloaded VALUES (NULL);
INSERT INTO upstream_null_first_reloaded VALUES (7);
SELECT min_value, max_value FROM upstream_null_first_bounds('upstream_null_first_reloaded');
SELECT upstream_null_first_plan('SELECT * FROM upstream_null_first_reloaded WHERE c > 10', 'Empty Result');
DROP FUNCTION upstream_null_first_plan;
DROP FUNCTION upstream_null_first_bounds;
DROP PROCEDURE upstream_null_first_clear_bounds;
DROP TABLE upstream_null_first_f, upstream_null_first_i, upstream_null_first_v, upstream_null_first_w,
  upstream_null_first_a, upstream_null_first_d, upstream_null_first_m, upstream_null_first_inl_added,
  upstream_null_first_inl_renamed, upstream_null_first_exp_null, upstream_null_first_later_null,
  upstream_null_first_exp_value, upstream_null_first_later_value, upstream_null_first_mc,
  upstream_null_first_mc_inl, upstream_null_first_many, upstream_null_first_many_value,
  upstream_null_first_updated, upstream_null_first_reloaded;
