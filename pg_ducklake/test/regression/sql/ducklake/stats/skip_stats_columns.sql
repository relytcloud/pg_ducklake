-- Upstream: test/sql/stats/skip_stats_columns.test
-- Skip: ducklake.set_option cannot pass a DuckDB list, so one column is skipped per table and NULL clears the option.
-- Skip: COPY ... FROM a Parquet file is not available for DuckLake tables; UPDATE, MERGE, and compaction are kept.
-- Columns in skip_stats_columns record no bounds, but keep their counts.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_skip_stats (id integer, s text, d double precision) USING ducklake;
SELECT table_id AS skip_stats_id FROM ducklake.ducklake_table
WHERE table_name = 'upstream_skip_stats' AND end_snapshot IS NULL \gset
INSERT INTO upstream_skip_stats VALUES (1, 'aaa', 1.5);
CALL ducklake.set_option('skip_stats_columns', 's', 'upstream_skip_stats'::regclass);
CALL ducklake.set_option('parquet_compression', 'zstd', 'upstream_skip_stats'::regclass);
-- Stored as a field id.
SELECT value, scope FROM ducklake.ducklake_metadata WHERE key = 'skip_stats_columns' AND scope_id = :skip_stats_id;
SELECT option_name, value FROM ducklake.options()
WHERE scope = 'TABLE' AND scope_entry = 'public.upstream_skip_stats' ORDER BY option_name;
-- Setting it mid-life must invalidate the table bounds.
INSERT INTO upstream_skip_stats VALUES (2, 'zzz', 2.5), (3, NULL, 'NaN');
SELECT c.column_name, f.min_value, f.max_value, f.value_count, f.null_count,
       f.column_size_bytes > 0 AS has_size, f.contains_nan
FROM ducklake.ducklake_file_column_stats f
JOIN ducklake.ducklake_column c USING (table_id, column_id)
WHERE f.table_id = :skip_stats_id
  AND f.data_file_id = (SELECT max(data_file_id) FROM ducklake.ducklake_data_file WHERE table_id = :skip_stats_id)
ORDER BY f.column_id;
SELECT min_value IS NULL AS no_min, max_value IS NULL AS no_max
FROM ducklake.ducklake_table_column_stats WHERE table_id = :skip_stats_id AND column_id = 2;
-- Rows outside the stale bounds are still found.
SELECT count(*) FILTER (WHERE s = 'zzz') AS zzz, count(*) FILTER (WHERE s >= 'b' AND s < 'c') AS b_range,
       count(*) FILTER (WHERE s IS NULL) AS nulls, min(s), max(s), count(*) FILTER (WHERE d = 'NaN') AS nans
FROM upstream_skip_stats;
-- UPDATE, MERGE, and compaction must not carry the pre-option bounds forward.
UPDATE upstream_skip_stats SET s = 'updated' WHERE id = 2;
MERGE INTO upstream_skip_stats t USING (SELECT 4 AS id, 'merged' AS s, 4.5::double precision AS d) m ON t.id = m.id
WHEN NOT MATCHED THEN INSERT VALUES (m.id, m.s, m.d);
SELECT count(*) > 0 AS merged FROM ducklake.merge_adjacent_files('upstream_skip_stats'::regclass);
SELECT count(*) FROM ducklake.ducklake_file_column_stats f JOIN ducklake.ducklake_data_file d USING (data_file_id)
WHERE f.table_id = :skip_stats_id AND f.column_id = 2 AND d.end_snapshot IS NULL AND f.min_value IS NOT NULL;
SELECT count(*), min(s), max(s) FROM upstream_skip_stats;
-- Ids are stored rather than names, so a rename must not re-enable the bounds.
ALTER TABLE upstream_skip_stats RENAME COLUMN s TO renamed;
INSERT INTO upstream_skip_stats VALUES (7, 'after rename', 7.5);
SELECT f.min_value IS NULL AS no_min, f.max_value IS NULL AS no_max
FROM ducklake.ducklake_file_column_stats f
WHERE f.table_id = :skip_stats_id AND f.column_id = 2
  AND f.data_file_id = (SELECT max(data_file_id) FROM ducklake.ducklake_data_file WHERE table_id = :skip_stats_id);
-- Clearing records bounds again, but the table bounds stay unknown while any live file is bound-less.
CALL ducklake.set_option('skip_stats_columns', NULL, 'upstream_skip_stats'::regclass);
INSERT INTO upstream_skip_stats VALUES (6, 'bounded', 6.5);
SELECT min_value, max_value FROM ducklake.ducklake_file_column_stats
WHERE table_id = :skip_stats_id AND column_id = 2
  AND data_file_id = (SELECT max(data_file_id) FROM ducklake.ducklake_data_file WHERE table_id = :skip_stats_id);
SELECT min_value IS NULL AS no_min, max_value IS NULL AS no_max
FROM ducklake.ducklake_table_column_stats WHERE table_id = :skip_stats_id AND column_id = 2;
DROP TABLE upstream_skip_stats;
