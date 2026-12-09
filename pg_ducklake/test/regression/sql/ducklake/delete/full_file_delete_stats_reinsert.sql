-- Upstream: test/sql/delete/full_file_delete_stats_reinsert.test
-- Dropping every file then re-inserting in the same transaction keeps column stats accurate.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_full_delete_reinsert USING ducklake AS
SELECT i::integer AS id FROM generate_series(0, 99) AS g(i);
SELECT table_id AS t_id FROM ducklake.ducklake_table
WHERE table_name = 'upstream_full_delete_reinsert' AND end_snapshot IS NULL \gset
BEGIN;
DELETE FROM upstream_full_delete_reinsert;
INSERT INTO upstream_full_delete_reinsert SELECT i FROM generate_series(200, 209) AS g(i);
COMMIT;
SELECT record_count FROM ducklake.ducklake_table_stats WHERE table_id = :t_id;
SELECT min_value, max_value FROM ducklake.ducklake_table_column_stats WHERE table_id = :t_id;
INSERT INTO upstream_full_delete_reinsert SELECT i FROM generate_series(50, 59) AS g(i);
SELECT count(*) FROM upstream_full_delete_reinsert WHERE id = 205;
SELECT count(*) FROM upstream_full_delete_reinsert WHERE id > 100;
SELECT count(*) FROM upstream_full_delete_reinsert;
DROP TABLE upstream_full_delete_reinsert;
