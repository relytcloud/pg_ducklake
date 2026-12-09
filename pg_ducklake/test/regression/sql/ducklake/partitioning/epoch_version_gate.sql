-- Upstream: test/sql/partitioning/epoch_version_gate.test
-- Upstream rejects epoch transforms on a DUCKLAKE_VERSION '1.0' catalog and allows them after migration.
-- pg_ducklake cannot create a 1.0 catalog here, so only the 1.1 half is asserted.
CREATE TABLE upstream_epoch_gate (id integer, dt date) USING ducklake;
CALL ducklake.set_partition('upstream_epoch_gate'::regclass, 'year(dt)');
CALL ducklake.set_partition('upstream_epoch_gate'::regclass, 'epoch_day(dt)');
INSERT INTO upstream_epoch_gate VALUES (1, DATE '2024-02-10');
SELECT count(*) >= 0 AS flush_ran FROM ducklake.flush_inlined_data('upstream_epoch_gate'::regclass);
SELECT pc.transform
FROM ducklake.ducklake_partition_column pc
JOIN ducklake.ducklake_partition_info pi USING (partition_id)
JOIN ducklake.ducklake_table t ON t.table_id = pi.table_id
WHERE t.table_name = 'upstream_epoch_gate' AND t.end_snapshot IS NULL AND pi.end_snapshot IS NULL;
SELECT id, dt FROM upstream_epoch_gate;
DROP TABLE upstream_epoch_gate;
