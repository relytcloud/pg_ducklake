-- Upstream: test/sql/table_changes/table_changes_rewrite_merged_twice.test
CREATE TABLE upstream_tc_rewrite_twice (id integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_tc_rewrite_twice'::regclass);
CALL ducklake.set_option('rewrite_delete_threshold', 0, 'upstream_tc_rewrite_twice'::regclass);
SELECT max(snapshot_id) AS s0 FROM ducklake.ducklake_snapshot \gset
INSERT INTO upstream_tc_rewrite_twice SELECT g FROM generate_series(0, 9) AS g;
INSERT INTO upstream_tc_rewrite_twice SELECT g FROM generate_series(10, 19) AS g;
DELETE FROM upstream_tc_rewrite_twice WHERE id = 0;
SELECT r['files_processed'] AS files_processed, r['files_created'] AS files_created
FROM ducklake.rewrite_data_files('upstream_tc_rewrite_twice'::regclass) AS r;
DELETE FROM upstream_tc_rewrite_twice WHERE id = 10;
SELECT r['files_processed'] AS files_processed, r['files_created'] AS files_created
FROM ducklake.rewrite_data_files('upstream_tc_rewrite_twice'::regclass) AS r;
SELECT r['files_processed'] AS files_processed, r['files_created'] AS files_created
FROM ducklake.merge_adjacent_files('upstream_tc_rewrite_twice'::regclass) AS r;
SELECT max(snapshot_id) - :s0 AS snapshots_written FROM ducklake.ducklake_snapshot;
SELECT count(*) FROM ducklake.list_files('upstream_tc_rewrite_twice'::regclass);
SELECT r['snapshot_id'] - :s0 AS snap, r['change_type'] AS change_type, count(*)
FROM ducklake.table_changes('upstream_tc_rewrite_twice'::regclass, :s0, :s0 + 7) AS r GROUP BY 1, 2 ORDER BY 1, 2;
SELECT count(*) FROM ducklake.table_insertions('upstream_tc_rewrite_twice'::regclass, :s0 + 4, :s0 + 7);
DROP TABLE upstream_tc_rewrite_twice;
