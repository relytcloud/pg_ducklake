-- Upstream: test/sql/quack/noop_partition_alter_data_files.test
-- Redundant partition alters must not poison data-file metadata.

CREATE TABLE upstream_noop_partition (part_key integer, vals text) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_noop_partition'::regclass);
CALL ducklake.set_partition('upstream_noop_partition'::regclass, 'part_key');
INSERT INTO upstream_noop_partition SELECT i % 2, concat('value_', i) FROM generate_series(0, 4) AS i;
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_noop_partition' AND end_snapshot IS NULL \gset
SELECT max(schema_version) AS schema_before FROM ducklake.ducklake_snapshot \gset

BEGIN;
CALL ducklake.set_partition('upstream_noop_partition'::regclass, 'part_key');
DELETE FROM upstream_noop_partition WHERE part_key = 0;
INSERT INTO upstream_noop_partition VALUES (0, 'replacement_a'), (0, 'replacement_b');
COMMIT;

SELECT count(*) FROM ducklake.ducklake_partition_info WHERE table_id = :tid AND end_snapshot IS NULL;
SELECT count(DISTINCT partition_id) FROM ducklake.ducklake_data_file WHERE table_id = :tid AND end_snapshot IS NULL;
SELECT max(schema_version) = :schema_before AS schema_version_unchanged FROM ducklake.ducklake_snapshot;
SELECT part_key, vals FROM upstream_noop_partition ORDER BY part_key, vals;

DROP TABLE upstream_noop_partition;
DELETE FROM ducklake.ducklake_metadata
WHERE key = 'data_inlining_row_limit' AND scope = 'table';
