-- Upstream: test/sql/issues/issue_1090_orphan_auto_compact.test
-- auto_compact = false turns off the orphan cleanup of CHECKPOINT.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_issue_1090 USING ducklake AS SELECT g AS i FROM generate_series(0, 9) AS g;
CALL ducklake.set_option('delete_older_than', '1 millisecond');
SELECT ducklake.raw_query($$
    SET VARIABLE upstream_orphan = (
        SELECT regexp_replace(data_file, '[^/]*$', '') || 'upstream_issue_1090_orphan.parquet'
        FROM ducklake_list_files('pgducklake', 'upstream_issue_1090', schema => 'public'))
$$);
SELECT ducklake.raw_query($$ COPY (SELECT 42 AS i) TO (getvariable('upstream_orphan')) (FORMAT parquet) $$);
SELECT * FROM ducklake.query($$
    SELECT count(*) AS orphans FROM ducklake_delete_orphaned_files('pgducklake', cleanup_all => true, dry_run => true)
    WHERE path = getvariable('upstream_orphan')
$$);
CALL ducklake.set_option('auto_compact', false);
SELECT * FROM ducklake.query($$
    SELECT count(*) AS orphans FROM ducklake_delete_orphaned_files('pgducklake', cleanup_all => true, dry_run => true)
$$);
SELECT ducklake.raw_query($$ CHECKPOINT pgducklake $$);
SELECT * FROM ducklake.query($$ SELECT count(*) AS orphan_on_disk FROM glob(getvariable('upstream_orphan')) $$);
-- The cleanup of files scheduled for deletion is not a compaction and keeps running.
CREATE TABLE upstream_issue_1090_dropped USING ducklake AS SELECT g AS i FROM generate_series(0, 9) AS g;
DROP TABLE upstream_issue_1090_dropped;
SELECT * FROM ducklake.query($$
    SELECT count(*) > 0 AS expired FROM ducklake_expire_snapshots('pgducklake', older_than => now())
$$);
SELECT * FROM ducklake.query($$
    SELECT count(*) AS scheduled FROM ducklake_cleanup_old_files('pgducklake', cleanup_all => true, dry_run => true)
    WHERE path LIKE '%/upstream_issue_1090_dropped/%'
$$);
-- Orphans belong to no table or schema, so turning auto_compact off there keeps their cleanup.
CALL ducklake.set_option('auto_compact', true);
CALL ducklake.set_option('auto_compact', false, 'public'::regnamespace);
CALL ducklake.set_option('auto_compact', false, 'upstream_issue_1090'::regclass);
SELECT ducklake.raw_query($$ CHECKPOINT pgducklake $$);
SELECT * FROM ducklake.query($$ SELECT count(*) AS orphan_on_disk FROM glob(getvariable('upstream_orphan')) $$);
SELECT count(*) FROM upstream_issue_1090;
SELECT ducklake.raw_query($$ RESET VARIABLE upstream_orphan $$);
DROP TABLE upstream_issue_1090;
DELETE FROM ducklake.ducklake_metadata WHERE key = 'auto_compact' AND scope IS NOT NULL;
DELETE FROM ducklake.ducklake_metadata WHERE key = 'delete_older_than' AND scope IS NULL;
CALL ducklake.recycle_ddb();
SELECT option_name, value, scope FROM ducklake.options()
WHERE option_name IN ('auto_compact', 'delete_older_than') ORDER BY 1, 3;
