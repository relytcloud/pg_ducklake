-- Upstream: test/sql/table_changes/table_changes_update_then_delete.test
-- Snapshot ids are printed relative to the snapshot of the insert (:s2). The inlined-deletion table is omitted.
CREATE TABLE upstream_tc_upd_del_t (id integer, v integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_tc_upd_del_t'::regclass);
INSERT INTO upstream_tc_upd_del_t SELECT g, 0 FROM generate_series(0, 2) AS g;
SELECT max(snapshot_id) AS s2 FROM ducklake.ducklake_snapshot \gset
BEGIN;
UPDATE upstream_tc_upd_del_t SET v = 1;
DELETE FROM upstream_tc_upd_del_t WHERE id = 0;
COMMIT;
SELECT r['rowid'] AS rowid, r['change_type'] AS change_type, r['id'] AS id, r['v'] AS v
FROM ducklake.table_changes('upstream_tc_upd_del_t'::regclass, :s2 + 1, :s2 + 1) AS r ORDER BY 1, 2;
-- later deletes from the file the update wrote
DELETE FROM upstream_tc_upd_del_t WHERE id = 1;
SELECT r['rowid'] AS rowid, r['change_type'] AS change_type, r['id'] AS id, r['v'] AS v
FROM ducklake.table_changes('upstream_tc_upd_del_t'::regclass, :s2 + 1, :s2 + 1) AS r ORDER BY 1, 2;
SELECT r['rowid'] AS rowid, r['change_type'] AS change_type, r['id'] AS id, r['v'] AS v
FROM ducklake.table_changes('upstream_tc_upd_del_t'::regclass, :s2 + 2, :s2 + 2) AS r ORDER BY 1, 2;
DELETE FROM upstream_tc_upd_del_t WHERE id = 2;
SELECT r['snapshot_id'] - :s2 AS snap, r['rowid'] AS rowid, r['change_type'] AS change_type, r['id'] AS id, r['v'] AS v
FROM ducklake.table_changes('upstream_tc_upd_del_t'::regclass, :s2 + 1, :s2 + 3) AS r ORDER BY 1, 2, 3;
SELECT r['snapshot_id'] - :s2 AS snap, r['rowid'] AS rowid, r['id'] AS id, r['v'] AS v
FROM ducklake.table_insertions('upstream_tc_upd_del_t'::regclass, :s2 + 1, :s2 + 3) AS r ORDER BY 1, 2;
SELECT r['snapshot_id'] - :s2 AS snap, r['rowid'] AS rowid, r['id'] AS id, r['v'] AS v
FROM ducklake.table_deletions('upstream_tc_upd_del_t'::regclass, :s2 + 1, :s2 + 3) AS r ORDER BY 1, 2;
-- a row inserted and deleted in one transaction never existed
CREATE TABLE upstream_tc_upd_del_w (id integer, v integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_tc_upd_del_w'::regclass);
BEGIN;
INSERT INTO upstream_tc_upd_del_w SELECT g, 0 FROM generate_series(0, 2) AS g;
DELETE FROM upstream_tc_upd_del_w WHERE id = 0;
COMMIT;
SELECT max(snapshot_id) AS sw FROM ducklake.ducklake_snapshot \gset
SELECT r['rowid'] AS rowid, r['change_type'] AS change_type, r['id'] AS id, r['v'] AS v
FROM ducklake.table_changes('upstream_tc_upd_del_w'::regclass, :sw, :sw) AS r ORDER BY 1, 2;
DROP TABLE upstream_tc_upd_del_t, upstream_tc_upd_del_w;
