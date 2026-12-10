-- Upstream: test/sql/table_changes/table_changes_start_after_last_snapshot.test
-- The two-connection half of the upstream test is not ported here.
CREATE TABLE upstream_tc_after_last (i integer) USING ducklake;
INSERT INTO upstream_tc_after_last VALUES (0);
SELECT max(snapshot_time) + interval '1 microsecond' AS after_last FROM ducklake.ducklake_snapshot \gset
SELECT count(*) FROM ducklake.table_changes('upstream_tc_after_last'::regclass, :'after_last'::timestamptz, now());
SELECT count(*) FROM ducklake.table_insertions('upstream_tc_after_last'::regclass, :'after_last'::timestamptz, now());
SELECT count(*) FROM ducklake.table_deletions('upstream_tc_after_last'::regclass, :'after_last'::timestamptz, now());
SELECT count(*) FROM ducklake.table_changes('upstream_tc_after_last'::regclass, now() - interval '1 week', now());
-- a later change is found from the same start
INSERT INTO upstream_tc_after_last VALUES (1);
SELECT r['change_type'] AS change_type, r['i'] AS i
FROM ducklake.table_changes('upstream_tc_after_last'::regclass, :'after_last'::timestamptz, now()) AS r;
SELECT count(*) FROM ducklake.time_travel('upstream_tc_after_last'::regclass, :'after_last'::timestamptz);
DROP TABLE upstream_tc_after_last;
