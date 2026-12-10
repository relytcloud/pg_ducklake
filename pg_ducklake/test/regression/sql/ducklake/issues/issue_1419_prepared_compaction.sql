-- Upstream: test/sql/issues/issue_1419_prepared_compaction.test
-- Prepared compaction functions are rebound on every execution.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CALL ducklake.set_option('rewrite_delete_threshold', 0);
CREATE TABLE upstream_issue_1419 (i integer) USING ducklake;
SELECT ducklake.raw_query($$ COPY (SELECT 1 AS i) TO '/tmp/pg_ducklake_testdata/upstream_issue_1419_f1.parquet' $$);
SELECT ducklake.raw_query($$ COPY (SELECT 2 AS i) TO '/tmp/pg_ducklake_testdata/upstream_issue_1419_f2.parquet' $$);
SELECT ducklake.raw_query($$
    CALL ducklake_add_data_files('pgducklake', 'upstream_issue_1419',
        '/tmp/pg_ducklake_testdata/upstream_issue_1419_f[12].parquet', schema => 'public')
$$);
PREPARE upstream_issue_1419_merge AS
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.merge_adjacent_files('upstream_issue_1419'::regclass) AS r;
PREPARE upstream_issue_1419_rewrite AS
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.rewrite_data_files('upstream_issue_1419'::regclass) AS r;
EXECUTE upstream_issue_1419_merge;
SELECT ducklake.raw_query($$ COPY (SELECT 3 AS i) TO '/tmp/pg_ducklake_testdata/upstream_issue_1419_f3.parquet' $$);
SELECT ducklake.raw_query($$
    CALL ducklake_add_data_files('pgducklake', 'upstream_issue_1419',
        '/tmp/pg_ducklake_testdata/upstream_issue_1419_f3.parquet', schema => 'public')
$$);
EXECUTE upstream_issue_1419_merge;
DELETE FROM upstream_issue_1419 WHERE i = 2;
EXECUTE upstream_issue_1419_rewrite;
DELETE FROM upstream_issue_1419 WHERE i = 3;
EXECUTE upstream_issue_1419_rewrite;
SELECT i, (SELECT count(*) FROM ducklake.list_files('upstream_issue_1419'::regclass)) AS files
FROM upstream_issue_1419;
DEALLOCATE upstream_issue_1419_merge;
DEALLOCATE upstream_issue_1419_rewrite;
DROP TABLE upstream_issue_1419;
CALL ducklake.set_option('rewrite_delete_threshold', 0.95);
