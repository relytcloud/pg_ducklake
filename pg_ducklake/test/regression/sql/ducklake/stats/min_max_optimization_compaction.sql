-- Upstream: test/sql/stats/min_max_optimization_compaction.test
-- Skip: PostgreSQL has no anonymous STRUCT column type, so the nested-column section is omitted.
-- Rewriting deletes away recomputes exact global stats, so MIN/MAX fold from metadata again.
CALL ducklake.set_option('data_inlining_row_limit', 100);
-- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
CREATE FUNCTION upstream_min_max_compaction_plan(q text, pat text) RETURNS text LANGUAGE plpgsql AS $$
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
CREATE TABLE upstream_min_max_compaction (i integer) USING ducklake;
CALL ducklake.set_option('rewrite_delete_threshold', 0, 'upstream_min_max_compaction'::regclass);
INSERT INTO upstream_min_max_compaction SELECT i FROM generate_series(1, 200) AS g(i);
DELETE FROM upstream_min_max_compaction WHERE i = 1;
DELETE FROM upstream_min_max_compaction WHERE i = 200;
SELECT min(i), max(i), count(*) FROM upstream_min_max_compaction;
SELECT upstream_min_max_compaction_plan(
  'SELECT min(i) FROM upstream_min_max_compaction', 'Table Scan') IS NULL AS folded;
SELECT count(*) AS rewritten FROM ducklake.rewrite_data_files('upstream_min_max_compaction'::regclass);
SELECT min(i), max(i), count(*) FROM upstream_min_max_compaction;
SELECT upstream_min_max_compaction_plan(
  'SELECT min(i), max(i) FROM upstream_min_max_compaction', 'Table Scan') IS NULL AS folded;
-- Inlined data is folded into the recompute.
CREATE TABLE upstream_min_max_compaction_mixed (i integer) USING ducklake;
CALL ducklake.set_option('rewrite_delete_threshold', 0, 'upstream_min_max_compaction_mixed'::regclass);
INSERT INTO upstream_min_max_compaction_mixed SELECT i FROM generate_series(1, 200) AS g(i);
INSERT INTO upstream_min_max_compaction_mixed SELECT i FROM generate_series(201, 250) AS g(i);
DELETE FROM upstream_min_max_compaction_mixed WHERE i = 1;
DELETE FROM upstream_min_max_compaction_mixed WHERE i = 200;
SELECT min(i), max(i), count(*) FROM upstream_min_max_compaction_mixed;
SELECT count(*) AS rewritten FROM ducklake.rewrite_data_files('upstream_min_max_compaction_mixed'::regclass);
SELECT min(i), max(i), count(*) FROM upstream_min_max_compaction_mixed;
SELECT upstream_min_max_compaction_plan(
  'SELECT min(i), max(i) FROM upstream_min_max_compaction_mixed', 'Table Scan') IS NULL AS folded;
-- A partial rewrite leaves deletes behind, so the recompute is skipped.
CREATE TABLE upstream_min_max_compaction_partial (i integer) USING ducklake;
CALL ducklake.set_option('rewrite_delete_threshold', 0.9, 'upstream_min_max_compaction_partial'::regclass);
INSERT INTO upstream_min_max_compaction_partial SELECT i FROM generate_series(1, 100) AS g(i);
SELECT * FROM ducklake.flush_inlined_data('upstream_min_max_compaction_partial'::regclass);
DELETE FROM upstream_min_max_compaction_partial WHERE i = 1;
SELECT count(*) AS rewritten FROM ducklake.rewrite_data_files('upstream_min_max_compaction_partial'::regclass);
SELECT min(i), max(i), count(*) FROM upstream_min_max_compaction_partial;
SELECT upstream_min_max_compaction_plan(
  'SELECT min(i) FROM upstream_min_max_compaction_partial', 'Table Scan') IS NULL AS folded;
-- Create, insert, delete, and rewrite in one transaction: the rewrite is a no-op.
CALL ducklake.set_option('rewrite_delete_threshold', 0);
BEGIN;
CREATE TABLE upstream_min_max_compaction_tx (i integer) USING ducklake;
INSERT INTO upstream_min_max_compaction_tx SELECT i FROM generate_series(1, 200) AS g(i);
DELETE FROM upstream_min_max_compaction_tx WHERE i = 1;
SELECT count(*) AS rewritten FROM ducklake.rewrite_data_files('upstream_min_max_compaction_tx'::regclass);
COMMIT;
SELECT min(i), max(i), count(*) FROM upstream_min_max_compaction_tx;
SELECT upstream_min_max_compaction_plan(
  'SELECT min(i) FROM upstream_min_max_compaction_tx', 'Table Scan') IS NULL AS folded;
DROP FUNCTION upstream_min_max_compaction_plan;
DROP TABLE upstream_min_max_compaction;
DROP TABLE upstream_min_max_compaction_mixed;
DROP TABLE upstream_min_max_compaction_partial;
DROP TABLE upstream_min_max_compaction_tx;
CALL ducklake.set_option('data_inlining_row_limit', 0);
