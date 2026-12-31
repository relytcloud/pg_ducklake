-- Upstream: test/sql/stats/variant_stats_large_counts.test
-- Variant stats counts above INT32_MAX survive a metadata round trip.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_variant_large_counts (v ducklake.variant) USING ducklake;
INSERT INTO upstream_variant_large_counts VALUES ('42');
SELECT table_id AS variant_large_counts_id FROM ducklake.ducklake_table
WHERE table_name = 'upstream_variant_large_counts' AND end_snapshot IS NULL \gset
SELECT substring(extra_stats from '"num_values":([0-9]+)') AS num_values
FROM ducklake.ducklake_table_column_stats WHERE table_id = :variant_large_counts_id;
UPDATE ducklake.ducklake_table_column_stats
SET extra_stats = replace(extra_stats, '"num_values":1,', '"num_values":3000000000,')
WHERE table_id = :variant_large_counts_id;
CALL ducklake.recycle_ddb();
INSERT INTO upstream_variant_large_counts VALUES ('43');
SELECT substring(extra_stats from '"num_values":([0-9]+)') AS num_values
FROM ducklake.ducklake_table_column_stats WHERE table_id = :variant_large_counts_id;
DROP TABLE upstream_variant_large_counts;
