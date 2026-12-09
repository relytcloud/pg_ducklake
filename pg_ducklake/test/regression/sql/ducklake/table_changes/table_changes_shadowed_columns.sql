-- Upstream: test/sql/table_changes/table_changes_shadowed_columns.test
-- The snapshot_id table deletes through delete files (upstream inlines them).
CREATE TABLE upstream_tc_shadow_t (rowid bigint, v integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_tc_shadow_t'::regclass);
INSERT INTO upstream_tc_shadow_t VALUES (0, 1), (0, 2), (0, 3);
UPDATE upstream_tc_shadow_t SET v = v + 10;
SELECT max(snapshot_id) AS s FROM ducklake.ducklake_snapshot \gset
SELECT r['change_type'] AS change_type, count(*), sum(r['v']::integer)
FROM ducklake.table_changes('upstream_tc_shadow_t'::regclass, :s, :s) AS r GROUP BY 1 ORDER BY 1;
SELECT r['snapshot_id'] = :s AS update_snapshot, r['rowid'] AS rowid, r['change_type'] AS change_type, r['rowid_1'] AS rowid_1, r['v'] AS v
FROM ducklake.table_changes('upstream_tc_shadow_t'::regclass, :s, :s) AS r WHERE r['rowid'] = 1 ORDER BY 3;

CREATE TABLE upstream_tc_shadow_u (snapshot_id bigint, v integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_tc_shadow_u'::regclass);
SELECT max(snapshot_id) AS u0 FROM ducklake.ducklake_snapshot \gset
INSERT INTO upstream_tc_shadow_u VALUES (0, 1), (0, 2);
DELETE FROM upstream_tc_shadow_u WHERE v = 1;
UPDATE upstream_tc_shadow_u SET v = 20 WHERE v = 2;
SELECT r['snapshot_id'] - :u0 AS snap, r['rowid'] AS rowid, r['change_type'] AS change_type, r['snapshot_id_1'] AS snapshot_id_1, r['v'] AS v
FROM ducklake.table_changes('upstream_tc_shadow_u'::regclass, :u0 + 1, :u0 + 3) AS r ORDER BY 1, 2, 3;
-- the insertions and deletions show the column of the table under another name
SELECT r['snapshot_id'] - :u0 AS snap, r['rowid'] AS rowid, r['snapshot_id_1'] AS snapshot_id_1, r['v'] AS v
FROM ducklake.table_deletions('upstream_tc_shadow_u'::regclass, :u0 + 1, :u0 + 3) AS r ORDER BY 1, 2;

CREATE TABLE upstream_tc_shadow_w (rowid_1 integer, rowid bigint, v integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_tc_shadow_w'::regclass);
INSERT INTO upstream_tc_shadow_w VALUES (7, 0, 1), (8, 0, 2);
UPDATE upstream_tc_shadow_w SET v = v + 10;
SELECT max(snapshot_id) AS s FROM ducklake.ducklake_snapshot \gset
SELECT r['snapshot_id'] = :s AS update_snapshot, r['rowid'] AS rowid, r['change_type'] AS change_type, r['rowid_1'] AS rowid_1, r['rowid_2'] AS rowid_2, r['v'] AS v
FROM ducklake.table_changes('upstream_tc_shadow_w'::regclass, :s, :s) AS r ORDER BY 2, 3;
DROP TABLE upstream_tc_shadow_t, upstream_tc_shadow_u, upstream_tc_shadow_w;
