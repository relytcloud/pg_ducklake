-- Upstream: test/sql/compaction/repro_merge_adjacent_zero_output.test
-- Empty inserts leave no data files to compact.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_compact_empty (id integer, payload text) USING ducklake;
INSERT INTO upstream_compact_empty SELECT i, 'x' FROM generate_series(1, 0) AS g(i);
INSERT INTO upstream_compact_empty SELECT i, 'x' FROM generate_series(1, 0) AS g(i);
INSERT INTO upstream_compact_empty SELECT i, 'x' FROM generate_series(1, 0) AS g(i);
INSERT INTO upstream_compact_empty SELECT i, 'x' FROM generate_series(1, 0) AS g(i);
SELECT count(*) AS data_files, coalesce(sum(f.record_count), 0) AS records
FROM ducklake.ducklake_data_file f
JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_compact_empty' AND t.end_snapshot IS NULL;
SELECT * FROM ducklake.merge_adjacent_files('upstream_compact_empty'::regclass);
SELECT count(*) FROM upstream_compact_empty;
DROP TABLE upstream_compact_empty;
