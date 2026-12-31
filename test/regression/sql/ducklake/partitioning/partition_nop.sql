-- Upstream: test/sql/partitioning/partition_nop.test
-- Repeating identical set/reset operations is a metadata and snapshot no-op.
CREATE TABLE upstream_partition_nop (part_key integer, val text) USING ducklake;
CREATE TABLE upstream_partition_nop_other (part_key integer, val text) USING ducklake;
CALL ducklake.set_partition('upstream_partition_nop'::regclass, 'part_key');
SELECT max(snapshot_id) AS after_first_set FROM ducklake.ducklake_snapshot \gset
CALL ducklake.set_partition('upstream_partition_nop'::regclass, 'part_key');
SELECT max(snapshot_id) = :after_first_set AS identical_set_is_noop FROM ducklake.ducklake_snapshot;
SELECT * FROM ducklake.get_partition('upstream_partition_nop'::regclass);
CALL ducklake.set_partition('upstream_partition_nop'::regclass, 'part_key', 'val');
SELECT max(snapshot_id) AS after_two_keys FROM ducklake.ducklake_snapshot \gset
CALL ducklake.set_partition('upstream_partition_nop'::regclass, 'part_key', 'val');
SELECT max(snapshot_id) = :after_two_keys AS identical_two_key_set_is_noop FROM ducklake.ducklake_snapshot;
SELECT * FROM ducklake.get_partition('upstream_partition_nop'::regclass);
CALL ducklake.set_partition('upstream_partition_nop'::regclass, 'val', 'part_key');
SELECT * FROM ducklake.get_partition('upstream_partition_nop'::regclass);
CALL ducklake.set_partition('upstream_partition_nop'::regclass, 'part_key', 'val');
SELECT * FROM ducklake.get_partition('upstream_partition_nop'::regclass);
CALL ducklake.set_partition('upstream_partition_nop_other'::regclass, 'val');
SELECT * FROM ducklake.get_partition('upstream_partition_nop_other'::regclass);
CALL ducklake.reset_partition('upstream_partition_nop'::regclass);
SELECT max(snapshot_id) AS after_reset FROM ducklake.ducklake_snapshot \gset
CALL ducklake.reset_partition('upstream_partition_nop'::regclass);
SELECT max(snapshot_id) = :after_reset AS identical_reset_is_noop FROM ducklake.ducklake_snapshot;
SELECT count(*) AS active_partition_keys FROM ducklake.get_partition('upstream_partition_nop'::regclass);
SELECT * FROM ducklake.get_partition('upstream_partition_nop_other'::regclass);
DROP TABLE upstream_partition_nop, upstream_partition_nop_other;
-- A redundant set in a transaction that also writes files keeps the existing partition id.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_partition_nop_tx (part_key integer, val text) USING ducklake;
CALL ducklake.set_partition('upstream_partition_nop_tx'::regclass, 'part_key');
INSERT INTO upstream_partition_nop_tx SELECT i % 2, 'thisisastring_' || i FROM generate_series(0, 4) AS g(i);
SELECT max(schema_version) AS schema_version_before FROM ducklake.ducklake_snapshot \gset
BEGIN;
CALL ducklake.set_partition('upstream_partition_nop_tx'::regclass, 'part_key');
DELETE FROM upstream_partition_nop_tx WHERE part_key = 0;
INSERT INTO upstream_partition_nop_tx VALUES (0, 'replacement_a'), (0, 'replacement_b');
COMMIT;
SELECT count(*) AS partition_infos
FROM ducklake.ducklake_partition_info p
JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_partition_nop_tx' AND t.end_snapshot IS NULL;
SELECT count(*) AS live_files,
       count(*) FILTER (WHERE f.partition_id IS DISTINCT FROM p.partition_id) AS files_with_other_partition_id,
       count(DISTINCT f.partition_id) AS distinct_partition_ids
FROM ducklake.ducklake_data_file f
JOIN ducklake.ducklake_table t USING (table_id)
LEFT JOIN ducklake.ducklake_partition_info p ON p.table_id = t.table_id AND p.end_snapshot IS NULL
WHERE t.table_name = 'upstream_partition_nop_tx' AND t.end_snapshot IS NULL AND f.end_snapshot IS NULL;
SELECT max(schema_version) = :schema_version_before AS schema_version_unchanged FROM ducklake.ducklake_snapshot;
SELECT * FROM upstream_partition_nop_tx ORDER BY part_key, val;
DROP TABLE upstream_partition_nop_tx;
