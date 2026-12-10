-- Upstream: test/sql/stats/stats_exactness_inlined.test
-- Inlined data produces exact min/max stats and flushing keeps the exactness.
CALL ducklake.set_option('data_inlining_row_limit', 10);
SET ducklake.enable_direct_insert = off;
CREATE TABLE upstream_stats_exact_inl (i integer, s text) USING ducklake;
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_stats_exact_inl' AND end_snapshot IS NULL \gset
INSERT INTO upstream_stats_exact_inl VALUES (1, 'hello'), (2, 'world');
SELECT count(*) AS data_files FROM ducklake.ducklake_data_file WHERE table_id = :tid;
-- inlined values are stored verbatim, so their stats are exact
SELECT min_value, max_value, min_is_exact, max_is_exact
FROM ducklake.ducklake_table_column_stats WHERE table_id = :tid ORDER BY column_id;
SELECT r['rows_flushed'] AS rows_flushed FROM ducklake.flush_inlined_data('upstream_stats_exact_inl'::regclass) r;
-- the flushed parquet file carries exactness
SELECT min_value, max_value, min_is_exact, max_is_exact
FROM ducklake.ducklake_file_column_stats WHERE table_id = :tid ORDER BY column_id;
SELECT min_value, max_value, min_is_exact, max_is_exact
FROM ducklake.ducklake_table_column_stats WHERE table_id = :tid ORDER BY column_id;
DROP TABLE upstream_stats_exact_inl;
RESET ducklake.enable_direct_insert;
CALL ducklake.set_option('data_inlining_row_limit', 0);
