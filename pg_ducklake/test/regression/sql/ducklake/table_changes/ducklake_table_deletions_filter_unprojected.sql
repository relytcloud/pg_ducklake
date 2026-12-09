-- Upstream: test/sql/table_changes/ducklake_table_deletions_filter_unprojected.test
-- Snapshot ids are printed relative to the snapshot before the first insert (:s0).
CREATE TABLE upstream_del_unproj_d (k integer, v integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_del_unproj_d'::regclass);
SELECT max(snapshot_id) AS s0 FROM ducklake.ducklake_snapshot \gset
-- s0+1: one data file with 5 rows (rowids 0..4 for k=1..5)
INSERT INTO upstream_del_unproj_d VALUES (1,10),(2,20),(3,30),(4,40),(5,50);
-- s0+2: delete k=2 (rowid 1)
DELETE FROM upstream_del_unproj_d WHERE k = 2;
-- s0+3: delete k=4 (rowid 3); accumulates into the same delete file
DELETE FROM upstream_del_unproj_d WHERE k = 4;
-- control: filter on a projected column
SELECT r['rowid'] AS rowid, r['snapshot_id'] - :s0 AS snap, r['k'] AS k
FROM ducklake.table_deletions('upstream_del_unproj_d'::regclass, :s0 + 1, :s0 + 3) AS r WHERE r['k'] > 0 ORDER BY r['rowid'];
-- filter on an unprojected column
SELECT r['rowid'] AS rowid, r['snapshot_id'] - :s0 AS snap, r['k'] AS k
FROM ducklake.table_deletions('upstream_del_unproj_d'::regclass, :s0 + 1, :s0 + 3) AS r WHERE r['v'] > 0 ORDER BY r['rowid'];
-- snapshot_id projected first
SELECT r['snapshot_id'] - :s0 AS snap, r['rowid'] AS rowid, r['k'] AS k
FROM ducklake.table_deletions('upstream_del_unproj_d'::regclass, :s0 + 1, :s0 + 3) AS r WHERE r['v'] > 0 ORDER BY r['rowid'];
-- data column projected first, rowid last
SELECT r['k'] AS k, r['snapshot_id'] - :s0 AS snap, r['rowid'] AS rowid
FROM ducklake.table_deletions('upstream_del_unproj_d'::regclass, :s0 + 1, :s0 + 3) AS r WHERE r['v'] > 0 ORDER BY r['rowid'];
-- rowid not projected
SELECT r['snapshot_id'] - :s0 AS snap, r['k'] AS k
FROM ducklake.table_deletions('upstream_del_unproj_d'::regclass, :s0 + 1, :s0 + 3) AS r WHERE r['v'] > 0 ORDER BY r['snapshot_id'];
-- per-snapshot filtering still works while filtering on unprojected v
SELECT r['rowid'] AS rowid, r['snapshot_id'] - :s0 AS snap, r['k'] AS k
FROM ducklake.table_deletions('upstream_del_unproj_d'::regclass, :s0 + 2, :s0 + 2) AS r WHERE r['v'] > 0 ORDER BY r['rowid'];
SELECT r['rowid'] AS rowid, r['snapshot_id'] - :s0 AS snap, r['k'] AS k
FROM ducklake.table_deletions('upstream_del_unproj_d'::regclass, :s0 + 3, :s0 + 3) AS r WHERE r['v'] > 0 ORDER BY r['rowid'];
-- empty result while filtering on an unprojected column
SELECT r['rowid'] AS rowid, r['snapshot_id'] - :s0 AS snap, r['k'] AS k
FROM ducklake.table_deletions('upstream_del_unproj_d'::regclass, :s0 + 1, :s0 + 3) AS r WHERE r['v'] > 1000 ORDER BY r['rowid'];
-- table_changes under a filter on an unprojected column
SELECT r['rowid'] AS rowid, r['snapshot_id'] - :s0 AS snap, r['change_type'] AS change_type
FROM ducklake.table_changes('upstream_del_unproj_d'::regclass, :s0 + 1, :s0 + 3) AS r
WHERE r['v'] > 0 AND r['change_type'] = 'delete' ORDER BY r['rowid'];

-- multiple data files: per-file row_id_start must be applied under filter-column removal
CREATE TABLE upstream_del_unproj_m (k integer, v integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_del_unproj_m'::regclass);
SELECT max(snapshot_id) AS m0 FROM ducklake.ducklake_snapshot \gset
INSERT INTO upstream_del_unproj_m VALUES (1,10),(2,20),(3,30);
INSERT INTO upstream_del_unproj_m VALUES (4,40),(5,50),(6,60);
DELETE FROM upstream_del_unproj_m WHERE k = 2;
DELETE FROM upstream_del_unproj_m WHERE k = 5;
SELECT r['rowid'] AS rowid, r['snapshot_id'] - :m0 AS snap, r['k'] AS k
FROM ducklake.table_deletions('upstream_del_unproj_m'::regclass, :m0, :m0 + 4) AS r WHERE r['v'] > 0 ORDER BY r['rowid'];
SELECT r['rowid'] AS rowid, r['snapshot_id'] - :m0 AS snap, r['k'] AS k
FROM ducklake.table_deletions('upstream_del_unproj_m'::regclass, :m0, :m0 + 4) AS r WHERE r['k'] > 0 ORDER BY r['rowid'];
DROP TABLE upstream_del_unproj_d, upstream_del_unproj_m;
