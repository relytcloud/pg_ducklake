-- Upstream: test/sql/partitioning/partition_nop_schema_version.test
CREATE TABLE upstream_part_nop_sv (part_key integer, value text) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_part_nop_sv'::regclass);
SELECT table_id AS tid FROM ducklake.ducklake_table WHERE table_name = 'upstream_part_nop_sv' AND end_snapshot IS NULL \gset
SELECT max(schema_version) AS v_created FROM ducklake.ducklake_schema_versions WHERE table_id = :tid \gset
CALL ducklake.set_partition('upstream_part_nop_sv'::regclass, 'part_key');
SELECT max(schema_version) AS v_partitioned FROM ducklake.ducklake_schema_versions WHERE table_id = :tid \gset
SELECT :v_partitioned > :v_created AS set_partition_bumps_schema_version;
INSERT INTO upstream_part_nop_sv VALUES (1, 'before_1'), (1, 'before_2');
SELECT count(*) FROM ducklake.list_files('upstream_part_nop_sv'::regclass);
-- Setting the same partitioning again should be a no-op for schema versions too.
CALL ducklake.set_partition('upstream_part_nop_sv'::regclass, 'part_key');
SELECT max(schema_version) = :v_partitioned AS repeated_set_is_noop FROM ducklake.ducklake_schema_versions WHERE table_id = :tid;
INSERT INTO upstream_part_nop_sv VALUES (1, 'after_1'), (1, 'after_2');
SELECT count(*) FROM ducklake.list_files('upstream_part_nop_sv'::regclass);
SELECT r['table_name'] AS table_name, r['files_processed'] AS files_processed, r['files_created'] AS files_created
FROM ducklake.merge_adjacent_files('upstream_part_nop_sv'::regclass) AS r;
SELECT count(*) FROM ducklake.list_files('upstream_part_nop_sv'::regclass);
SELECT part_key, value FROM upstream_part_nop_sv ORDER BY 1, 2;
CALL ducklake.set_partition('upstream_part_nop_sv'::regclass, 'part_key', 'value');
SELECT max(schema_version) > :v_partitioned AS new_spec_bumps_schema_version FROM ducklake.ducklake_schema_versions WHERE table_id = :tid;
DROP TABLE upstream_part_nop_sv;
