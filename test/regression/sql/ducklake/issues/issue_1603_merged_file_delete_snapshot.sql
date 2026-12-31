-- Upstream: test/sql/issues/issue_1603_merged_file_delete_snapshot.test
-- A delete from a data file with rows of several snapshots is dated to the snapshot of the delete.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_issue_1603_t (id integer) USING ducklake;
SELECT max(snapshot_id) AS s0 FROM ducklake.ducklake_snapshot \gset
INSERT INTO upstream_issue_1603_t VALUES (1);
INSERT INTO upstream_issue_1603_t VALUES (2);
-- The merge writes one file that stores the insert snapshot of each row.
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.merge_adjacent_files('upstream_issue_1603_t'::regclass) AS r;
DELETE FROM upstream_issue_1603_t WHERE id = 1;
SELECT max(snapshot_id) AS s_delete FROM ducklake.ducklake_snapshot \gset
SELECT :s_delete - :s0 AS snapshots_since_create;
SELECT r['snapshot_id']::bigint - :s0 AS snapshot_offset, r['rowid']::bigint AS rowid, r['id']::integer AS id
FROM ducklake.table_deletions('upstream_issue_1603_t'::regclass, :s_delete, :s_delete) AS r;
-- A filter on the snapshot sees the snapshot of the delete as well.
SELECT r['snapshot_id']::bigint - :s0 AS snapshot_offset, r['rowid']::bigint AS rowid, r['id']::integer AS id
FROM ducklake.table_deletions('upstream_issue_1603_t'::regclass, :s0, :s_delete) AS r
WHERE r['snapshot_id']::bigint > :s0 + 2;
SELECT r['snapshot_id']::bigint - :s0 AS snapshot_offset, r['rowid']::bigint AS rowid,
       r['change_type']::text AS change_type, r['id']::integer AS id
FROM ducklake.table_changes('upstream_issue_1603_t'::regclass, :s0, :s_delete) AS r ORDER BY 1, 2, 3;
-- An update of a merged file.
UPDATE upstream_issue_1603_t SET id = 20 WHERE id = 2;
SELECT r['snapshot_id']::bigint - :s0 AS snapshot_offset, r['rowid']::bigint AS rowid,
       r['change_type']::text AS change_type, r['id']::integer AS id
FROM ducklake.table_changes('upstream_issue_1603_t'::regclass, :s_delete + 1, :s_delete + 1) AS r ORDER BY 1, 2, 3;

-- A delete from a file flushed from inlined data.
CREATE TABLE upstream_issue_1603_f (id integer) USING ducklake;
SELECT max(snapshot_id) AS f0 FROM ducklake.ducklake_snapshot \gset
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_issue_1603_f'::regclass);
INSERT INTO upstream_issue_1603_f VALUES (1);
INSERT INTO upstream_issue_1603_f VALUES (2);
SELECT count(*) AS flushed_tables FROM ducklake.flush_inlined_data('upstream_issue_1603_f'::regclass);
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_issue_1603_f'::regclass);
DELETE FROM upstream_issue_1603_f WHERE id = 2;
SELECT max(snapshot_id) AS f_end FROM ducklake.ducklake_snapshot \gset
SELECT :f_end - :f0 AS snapshots_since_create;
SELECT r['snapshot_id']::bigint - :f0 AS snapshot_offset, r['rowid']::bigint AS rowid,
       r['change_type']::text AS change_type, r['id']::integer AS id
FROM ducklake.table_changes('upstream_issue_1603_f'::regclass, :f0, :f_end) AS r ORDER BY 1, 2, 3;
DROP TABLE upstream_issue_1603_t;
DROP TABLE upstream_issue_1603_f;
DELETE FROM ducklake.ducklake_metadata WHERE key = 'data_inlining_row_limit' AND scope = 'table';
