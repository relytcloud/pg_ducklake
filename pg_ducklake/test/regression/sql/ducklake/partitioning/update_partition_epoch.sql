-- Upstream: test/sql/partitioning/update_partition_epoch.test
-- UPDATE on a table partitioned by a mix of identity and epoch transforms.
SET datestyle TO ISO;
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_update_part_epoch (p text, ts timestamp, v text) USING ducklake;
CALL ducklake.set_partition('upstream_update_part_epoch'::regclass, 'p', 'epoch_day(ts)');
INSERT INTO upstream_update_part_epoch VALUES ('p1', TIMESTAMP '2026-02-05', 'va');
INSERT INTO upstream_update_part_epoch VALUES ('p2', TIMESTAMP '2026-03-10', 'vb');
UPDATE upstream_update_part_epoch SET p = 'p3' WHERE v = 'va';
SELECT p, ts, v FROM upstream_update_part_epoch ORDER BY p;
-- update a non-partition column
UPDATE upstream_update_part_epoch SET v = 'vc' WHERE p = 'p2';
SELECT p, ts, v FROM upstream_update_part_epoch ORDER BY p;
-- update the timestamp used in the epoch partition transform
UPDATE upstream_update_part_epoch SET ts = TIMESTAMP '2026-06-15' WHERE p = 'p3';
SELECT p, ts, v FROM upstream_update_part_epoch ORDER BY p;
-- the rewritten row landed in the new epoch-day directory (2026-06-15 = day 20619)
SELECT count(*) FROM ducklake.ducklake_data_file f JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_update_part_epoch' AND t.end_snapshot IS NULL AND f.end_snapshot IS NULL
  AND f.path LIKE '%p=p3/%' AND f.path LIKE '%epoch_day=20619/%';
DROP TABLE upstream_update_part_epoch;
