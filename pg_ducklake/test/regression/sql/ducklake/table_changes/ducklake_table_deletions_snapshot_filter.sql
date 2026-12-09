-- Upstream: test/sql/table_changes/ducklake_table_deletions_snapshot_filter.test
CREATE TABLE upstream_del_snap_filter (i bigint, v bigint) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_del_snap_filter'::regclass);
INSERT INTO upstream_del_snap_filter SELECT g, g * 10 FROM generate_series(0, 999) AS g;
UPDATE upstream_del_snap_filter SET v = v + 1 WHERE i % 100 = 2;
SELECT max(snapshot_id) AS s3 FROM ducklake.ducklake_snapshot \gset
UPDATE upstream_del_snap_filter SET v = v + 1 WHERE i % 100 = 5;
SELECT max(snapshot_id) AS s4 FROM ducklake.ducklake_snapshot \gset
-- Each deleted row must be filtered using its own snapshot, including when rowid is unprojected.
SELECT r['snapshot_id'] - :s3 AS snapshot_offset, count(*)
FROM ducklake.table_deletions('upstream_del_snap_filter'::regclass, :s3, :s4) AS r WHERE r['snapshot_id'] = :s4 GROUP BY 1;
SELECT r['rowid'] AS rowid, r['i'] AS i
FROM ducklake.table_deletions('upstream_del_snap_filter'::regclass, :s3, :s4) AS r
WHERE r['snapshot_id'] = :s4 AND r['i'] < 200 ORDER BY 1, 2;
-- Keep the small build side on the right so its runtime join filters target the deletion scan.
SELECT ducklake.raw_query($$ SET disabled_optimizers = 'build_side_probe_side' $$);
SELECT d['snapshot_id'] - :s3 AS snapshot_offset, d['rowid'] AS rowid, d['i'] AS i
FROM ducklake.table_deletions('upstream_del_snap_filter'::regclass, :s3, :s4) AS d
JOIN (VALUES (:s4::bigint, 5::bigint), (:s4, 105)) v(snapshot_id, rowid)
  ON d['snapshot_id'] = v.snapshot_id AND d['rowid'] = v.rowid
ORDER BY 1, 2, 3;
SELECT ducklake.raw_query($$ SET disabled_optimizers = '' $$);
SELECT r['change_type'] AS change_type, count(*)
FROM ducklake.table_changes('upstream_del_snap_filter'::regclass, :s3, :s4) AS r GROUP BY 1 ORDER BY 1;
DROP TABLE upstream_del_snap_filter;
