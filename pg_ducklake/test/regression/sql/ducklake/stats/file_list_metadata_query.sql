-- Upstream: test/sql/stats/file_list_metadata_query.test
-- Skip: the assertions on the postgres_query() statement shape only apply to the postgres_scanner metadata backend;
-- the metadata catalog is read in-process through SPI and leaves no DuckLakeMetadata log.
-- File lists combine partition values, delete files, column stats, and Top-N ordering.
CALL ducklake.set_option('data_inlining_row_limit', 0);
-- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
CREATE FUNCTION upstream_file_list_plan(q text, pat text) RETURNS text LANGUAGE plpgsql AS $$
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
CREATE TABLE upstream_file_list (ts timestamp, bucket_key text) USING ducklake;
CALL ducklake.set_partition('upstream_file_list'::regclass, 'bucket(4, bucket_key)');
INSERT INTO upstream_file_list VALUES (timestamp '2026-01-01', 'bucket');
INSERT INTO upstream_file_list VALUES
  (timestamp '2026-01-02', 'bucket'), (timestamp '2026-01-03', 'bucket'), (timestamp '2026-01-04', 'other');
SELECT max(snapshot_id) AS file_list_before_delete FROM ducklake.ducklake_snapshot \gset
DELETE FROM upstream_file_list WHERE ts = timestamp '2026-01-03';
-- The current snapshot must honor the partial delete file.
SELECT ts FROM upstream_file_list
WHERE ts >= timestamp '2026-01-02' AND bucket_key = 'bucket' ORDER BY ts DESC NULLS LAST LIMIT 1;
-- The same file list at the earlier snapshot must not apply the later delete.
SELECT r['ts'] AS ts FROM ducklake.time_travel('upstream_file_list'::regclass, :file_list_before_delete) AS r
WHERE r['ts'] >= timestamp '2026-01-02' AND r['bucket_key'] = 'bucket' ORDER BY r['ts'] DESC NULLS LAST LIMIT 1;
-- Files written before a column was added have no stats row for it and must remain eligible.
ALTER TABLE upstream_file_list ADD COLUMN score integer;
SELECT ts FROM upstream_file_list
WHERE ts = timestamp '2026-01-01' AND score IS NULL ORDER BY score DESC NULLS LAST LIMIT 1;
-- An all-NULL column has NULL min/max stats and must likewise remain eligible.
INSERT INTO upstream_file_list VALUES (timestamp '2026-01-05', 'bucket', NULL);
SELECT ts FROM upstream_file_list
WHERE ts = timestamp '2026-01-05' AND score IS NULL ORDER BY score DESC NULLS LAST LIMIT 1;
-- real stats serve both static pruning and Top-N ordering.
CREATE TABLE upstream_file_list_float (value real) USING ducklake;
INSERT INTO upstream_file_list_float VALUES (0.25);
INSERT INTO upstream_file_list_float VALUES (2.5);
SELECT value = 2.5::real AS is_max FROM upstream_file_list_float WHERE value > 1::real ORDER BY value DESC NULLS LAST LIMIT 1;
SELECT upstream_file_list_plan(
  'SELECT value FROM upstream_file_list_float WHERE value > 1::real ORDER BY value DESC NULLS LAST LIMIT 1',
  'Total Files Read: \d+');
-- Join-filter stats and Top-N ordering can require different columns in the same file list.
CREATE TABLE upstream_file_list_probe (k bigint, score bigint) USING ducklake;
INSERT INTO upstream_file_list_probe SELECT i, 300 - i FROM generate_series(0, 99) AS g(i);
INSERT INTO upstream_file_list_probe SELECT i, 300 - i FROM generate_series(100, 199) AS g(i);
INSERT INTO upstream_file_list_probe SELECT i, 300 - i FROM generate_series(200, 299) AS g(i);
CREATE TABLE upstream_file_list_build (k bigint) USING ducklake;
INSERT INTO upstream_file_list_build VALUES (0), (299);
SELECT p.score FROM upstream_file_list_probe p JOIN upstream_file_list_build b ON p.k = b.k
ORDER BY p.score DESC NULLS LAST LIMIT 1;
DROP FUNCTION upstream_file_list_plan;
DROP TABLE upstream_file_list;
DROP TABLE upstream_file_list_float;
DROP TABLE upstream_file_list_probe;
DROP TABLE upstream_file_list_build;
