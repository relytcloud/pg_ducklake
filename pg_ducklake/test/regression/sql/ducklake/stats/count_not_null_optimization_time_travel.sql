-- Upstream: test/sql/stats/count_not_null_optimization_time_travel.test
-- Skip: a catalog pinned with ATTACH ... (SNAPSHOT_VERSION) cannot be expressed; the lake is attached once.
-- Recomputed column stats must not be applied to time travel or change feeds of older snapshots.
CALL ducklake.set_option('data_inlining_row_limit', 0);
-- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
CREATE FUNCTION upstream_count_not_null_plan(q text, pat text) RETURNS text LANGUAGE plpgsql AS $$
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
CREATE TABLE upstream_count_not_null (i integer) USING ducklake;
CALL ducklake.set_option('rewrite_delete_threshold', 0, 'upstream_count_not_null'::regclass);
INSERT INTO upstream_count_not_null VALUES (NULL), (1);
SELECT max(snapshot_id) AS count_not_null_v FROM ducklake.ducklake_snapshot \gset
DELETE FROM upstream_count_not_null WHERE i IS NULL;
SELECT count(*) AS rewritten FROM ducklake.rewrite_data_files('upstream_count_not_null'::regclass);
SELECT upstream_count_not_null_plan(
  'SELECT count(i) FROM upstream_count_not_null', 'Table Scan') IS NULL AS folded;
SELECT count(i), count(*) FROM upstream_count_not_null;
SELECT count(r['i']), count(*)
FROM ducklake.time_travel('upstream_count_not_null'::regclass, :count_not_null_v) AS r;
SELECT count(*)
FROM ducklake.time_travel('upstream_count_not_null'::regclass, :count_not_null_v) AS r
WHERE r['i'] IS NULL;
SELECT count(r['i']), count(*)
FROM ducklake.table_insertions('upstream_count_not_null'::regclass, :count_not_null_v, :count_not_null_v) AS r;
DROP FUNCTION upstream_count_not_null_plan;
DROP TABLE upstream_count_not_null;
