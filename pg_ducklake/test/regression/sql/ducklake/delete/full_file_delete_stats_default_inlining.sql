-- Upstream: test/sql/delete/full_file_delete_stats_default_inlining.test
-- Whole-file-drop stats accounting with inlined file deletes active (row limit 10, the upstream default).
CALL ducklake.set_option('data_inlining_row_limit', 10);
-- A whole-file delete at or below the inline limit still drops the data file.
CREATE TABLE upstream_full_delete_small USING ducklake AS
SELECT i::integer AS id FROM generate_series(0, 4) AS g(i);
SELECT count(*) AS flushed_tables FROM ducklake.flush_inlined_data('upstream_full_delete_small'::regclass);
SELECT table_id AS small_id FROM ducklake.ducklake_table
WHERE table_name = 'upstream_full_delete_small' AND end_snapshot IS NULL \gset
SELECT count(*) FROM ducklake.ducklake_data_file WHERE table_id = :small_id AND end_snapshot IS NULL;
\set QUIET off
DELETE FROM upstream_full_delete_small;
SELECT count(*) FROM upstream_full_delete_small;
SELECT count(*) FROM ducklake.ducklake_data_file WHERE table_id = :small_id AND end_snapshot IS NULL;
SELECT record_count, file_size_bytes FROM ducklake.ducklake_table_stats WHERE table_id = :small_id;

-- A delete larger than the inline limit that empties the file drops it.
CREATE TABLE upstream_full_delete_dropped USING ducklake AS
SELECT i::integer AS id FROM generate_series(0, 99) AS g(i);
SELECT table_id AS dropped_id FROM ducklake.ducklake_table
WHERE table_name = 'upstream_full_delete_dropped' AND end_snapshot IS NULL \gset
SELECT count(*) FROM ducklake.ducklake_data_file WHERE table_id = :dropped_id AND end_snapshot IS NULL;
DELETE FROM upstream_full_delete_dropped;
SELECT count(*) FROM upstream_full_delete_dropped;
SELECT count(*) FROM ducklake.ducklake_data_file WHERE table_id = :dropped_id AND end_snapshot IS NULL;
SELECT record_count, file_size_bytes FROM ducklake.ducklake_table_stats WHERE table_id = :dropped_id;

-- A delete within the inline limit is inlined: the data file stays active and stats are unchanged.
CREATE TABLE upstream_full_delete_inlined USING ducklake AS
SELECT i::integer AS id FROM generate_series(0, 99) AS g(i);
SELECT table_id AS inlined_id FROM ducklake.ducklake_table
WHERE table_name = 'upstream_full_delete_inlined' AND end_snapshot IS NULL \gset
DELETE FROM upstream_full_delete_inlined WHERE id < 5;
SELECT count(*) FROM upstream_full_delete_inlined;
SELECT count(*) FROM ducklake.ducklake_data_file WHERE table_id = :inlined_id AND end_snapshot IS NULL;
SELECT count(*) FROM ducklake.ducklake_delete_file WHERE table_id = :inlined_id;
SELECT record_count FROM ducklake.ducklake_table_stats WHERE table_id = :inlined_id;
\set QUIET on
DROP TABLE upstream_full_delete_small, upstream_full_delete_dropped, upstream_full_delete_inlined;
CALL ducklake.set_option('data_inlining_row_limit', 0);
