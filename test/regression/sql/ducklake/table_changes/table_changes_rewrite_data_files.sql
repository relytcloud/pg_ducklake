-- Upstream: test/sql/table_changes/table_changes_rewrite_data_files.test
-- Both deletes go to delete files; snapshot ids are printed relative to the snapshot before the first insert (:s0).
CREATE TABLE upstream_tc_rewrite (id integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_tc_rewrite'::regclass);
CALL ducklake.set_option('rewrite_delete_threshold', 0, 'upstream_tc_rewrite'::regclass);
SELECT table_id AS tid FROM ducklake.ducklake_table WHERE table_name = 'upstream_tc_rewrite' AND end_snapshot IS NULL \gset
SELECT max(snapshot_id) AS s0 FROM ducklake.ducklake_snapshot \gset
INSERT INTO upstream_tc_rewrite SELECT g FROM generate_series(0, 9) AS g;
DELETE FROM upstream_tc_rewrite WHERE id < 3;
DELETE FROM upstream_tc_rewrite WHERE id = 3;
SELECT r['files_processed'] AS files_processed, r['files_created'] AS files_created
FROM ducklake.rewrite_data_files('upstream_tc_rewrite'::regclass) AS r;
-- s0+4 is the rewrite
SELECT changes_made = 'rewrite_delete:' || :tid AS rewrite_snapshot FROM ducklake.ducklake_snapshot_changes WHERE snapshot_id = :s0 + 4;
SELECT count(*) FROM ducklake.table_insertions('upstream_tc_rewrite'::regclass, :s0 + 4, :s0 + 4);
SELECT count(*) FROM ducklake.table_deletions('upstream_tc_rewrite'::regclass, :s0 + 4, :s0 + 4);
SELECT count(*) FROM ducklake.table_changes('upstream_tc_rewrite'::regclass, :s0 + 4, :s0 + 4);
SELECT r['snapshot_id'] - :s0 AS snap, r['rowid'] AS rowid, r['change_type'] AS change_type, r['id'] AS id
FROM ducklake.table_changes('upstream_tc_rewrite'::regclass, :s0, :s0 + 4) AS r ORDER BY 1, 2, 3, 4;
SELECT r['snapshot_id'] - :s0 AS snap, r['rowid'] AS rowid, r['change_type'] AS change_type, r['id'] AS id
FROM ducklake.table_changes('upstream_tc_rewrite'::regclass, :s0 + 2, :s0 + 4) AS r ORDER BY 1, 2, 3, 4;
-- merge the rewritten file with a newer one
INSERT INTO upstream_tc_rewrite SELECT g FROM generate_series(100, 102) AS g;
SELECT r['files_processed'] AS files_processed, r['files_created'] AS files_created
FROM ducklake.merge_adjacent_files('upstream_tc_rewrite'::regclass) AS r;
SELECT count(*) FROM ducklake.list_files('upstream_tc_rewrite'::regclass);
SELECT r['rowid'] AS rowid, r['id'] AS id
FROM ducklake.table_insertions('upstream_tc_rewrite'::regclass, :s0 + 4, :s0 + 6) AS r ORDER BY 1, 2;
SELECT count(*) FROM ducklake.table_insertions('upstream_tc_rewrite'::regclass, :s0, :s0 + 6);
SELECT count(*) FROM ducklake.table_changes('upstream_tc_rewrite'::regclass, :s0, :s0 + 6) AS r WHERE r['change_type']::text LIKE 'update%';
-- changes after the rewrite are reported as before
UPDATE upstream_tc_rewrite SET id = 50 WHERE id = 5;
DELETE FROM upstream_tc_rewrite WHERE id = 6;
SELECT r['snapshot_id'] - :s0 AS snap, r['rowid'] AS rowid, r['change_type'] AS change_type, r['id'] AS id
FROM ducklake.table_changes('upstream_tc_rewrite'::regclass, :s0 + 7, :s0 + 8) AS r ORDER BY 1, 2, 3, 4;
SELECT r['files_processed'] AS files_processed, r['files_created'] AS files_created
FROM ducklake.rewrite_data_files('upstream_tc_rewrite'::regclass) AS r;
SELECT changes_made = 'rewrite_delete:' || :tid AS rewrite_snapshot FROM ducklake.ducklake_snapshot_changes WHERE snapshot_id = :s0 + 9;
SELECT count(*) FROM ducklake.table_changes('upstream_tc_rewrite'::regclass, :s0 + 9, :s0 + 9);
SELECT count(*) FROM ducklake.table_changes('upstream_tc_rewrite'::regclass, :s0 + 9, :s0 + 4);
SELECT r['snapshot_id'] - :s0 AS snap, r['rowid'] AS rowid, r['change_type'] AS change_type, r['id'] AS id
FROM ducklake.table_changes('upstream_tc_rewrite'::regclass, :s0 + 5, :s0 + 9) AS r ORDER BY 1, 2, 3, 4;
SELECT ducklake.rowid() AS rowid, id FROM upstream_tc_rewrite ORDER BY 1, 2;
DROP TABLE upstream_tc_rewrite;
