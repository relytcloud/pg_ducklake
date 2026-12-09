-- Upstream: test/sql/delete/full_file_delete_stats.test
-- Deletes that drop a whole data file decrement table stats.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_full_delete_stats USING ducklake AS
SELECT i::integer AS id FROM generate_series(0, 99) AS g(i);
SELECT table_id AS t_id FROM ducklake.ducklake_table
WHERE table_name = 'upstream_full_delete_stats' AND end_snapshot IS NULL \gset
SELECT file_size_bytes AS initial_size FROM ducklake.ducklake_table_stats WHERE table_id = :t_id \gset
\set QUIET off
-- A partial delete leaves the data file active, so table stats are unchanged.
DELETE FROM upstream_full_delete_stats WHERE id < 30;
SELECT count(*) FROM ducklake.ducklake_delete_file WHERE table_id = :t_id AND end_snapshot IS NULL;
SELECT record_count, next_row_id, file_size_bytes = :initial_size AS same_size
FROM ducklake.ducklake_table_stats WHERE table_id = :t_id;
-- Deleting the remaining rows drops the file and decrements the stats to zero.
DELETE FROM upstream_full_delete_stats WHERE id >= 30;
SELECT count(*) FROM upstream_full_delete_stats;
SELECT count(*) FROM ducklake.ducklake_data_file WHERE table_id = :t_id AND end_snapshot IS NULL;
SELECT record_count, next_row_id, file_size_bytes FROM ducklake.ducklake_table_stats WHERE table_id = :t_id;
SELECT min_value IS NULL AS min_is_null, max_value IS NULL AS max_is_null
FROM ducklake.ducklake_table_column_stats WHERE table_id = :t_id;

CREATE TABLE upstream_full_delete_partial USING ducklake AS
SELECT i::integer AS id FROM generate_series(0, 199) AS g(i);
SELECT table_id AS partial_id FROM ducklake.ducklake_table
WHERE table_name = 'upstream_full_delete_partial' AND end_snapshot IS NULL \gset
INSERT INTO upstream_full_delete_partial SELECT i FROM generate_series(1000, 1199) AS g(i);
DELETE FROM upstream_full_delete_partial WHERE id < 200;
SELECT record_count, next_row_id FROM ducklake.ducklake_table_stats WHERE table_id = :partial_id;
SELECT count(*) FROM ducklake.ducklake_table_column_stats WHERE table_id = :partial_id;

-- Re-insert after the drop in the same connection starts from the decremented base.
INSERT INTO upstream_full_delete_stats SELECT i FROM generate_series(100, 109) AS g(i);
SELECT count(*), min(id), max(id) FROM upstream_full_delete_stats;
SELECT record_count, next_row_id FROM ducklake.ducklake_table_stats WHERE table_id = :t_id;
SELECT min_value, max_value FROM ducklake.ducklake_table_column_stats WHERE table_id = :t_id;

CREATE TABLE upstream_full_delete_merge USING ducklake AS
SELECT i::integer AS id FROM generate_series(0, 49) AS g(i);
INSERT INTO upstream_full_delete_merge SELECT i FROM generate_series(50, 99) AS g(i);
INSERT INTO upstream_full_delete_merge SELECT i FROM generate_series(100, 149) AS g(i);
INSERT INTO upstream_full_delete_merge SELECT i FROM generate_series(150, 199) AS g(i);
SELECT table_id AS merge_id FROM ducklake.ducklake_table
WHERE table_name = 'upstream_full_delete_merge' AND end_snapshot IS NULL \gset
SELECT count(*) AS merges FROM ducklake.merge_adjacent_files('upstream_full_delete_merge'::regclass);
DELETE FROM upstream_full_delete_merge;
SELECT record_count, next_row_id, file_size_bytes FROM ducklake.ducklake_table_stats WHERE table_id = :merge_id;

CREATE TABLE upstream_full_delete_rewrite USING ducklake AS
SELECT i::integer AS id FROM generate_series(0, 49) AS g(i);
INSERT INTO upstream_full_delete_rewrite SELECT i FROM generate_series(50, 99) AS g(i);
INSERT INTO upstream_full_delete_rewrite SELECT i FROM generate_series(100, 149) AS g(i);
INSERT INTO upstream_full_delete_rewrite SELECT i FROM generate_series(150, 199) AS g(i);
SELECT table_id AS rewrite_id FROM ducklake.ducklake_table
WHERE table_name = 'upstream_full_delete_rewrite' AND end_snapshot IS NULL \gset
DELETE FROM upstream_full_delete_rewrite WHERE id % 2 = 0;
SELECT ducklake.raw_query($$
    CALL ducklake_rewrite_data_files('pgducklake', 'upstream_full_delete_rewrite', schema => 'public', delete_threshold => 0)
$$);
SELECT count(*) AS active_delete_files FROM ducklake.ducklake_delete_file
WHERE table_id = :rewrite_id AND end_snapshot IS NULL;
DELETE FROM upstream_full_delete_rewrite;
SELECT record_count, next_row_id, file_size_bytes FROM ducklake.ducklake_table_stats WHERE table_id = :rewrite_id;
\set QUIET on
DROP TABLE upstream_full_delete_stats, upstream_full_delete_partial, upstream_full_delete_merge,
    upstream_full_delete_rewrite;
