-- Upstream: test/sql/stats/table_stats_null_totals.test
-- A table stats row without totals keeps its row ids and is updated in place.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_null_totals (i integer) USING ducklake;
SELECT table_id AS null_totals_id FROM ducklake.ducklake_table
WHERE table_name = 'upstream_null_totals' AND end_snapshot IS NULL \gset
INSERT INTO upstream_null_totals VALUES (10), (11);
INSERT INTO upstream_null_totals VALUES (20), (21);
UPDATE ducklake.ducklake_table_stats SET record_count = NULL WHERE table_id = :null_totals_id;
CALL ducklake.recycle_ddb();
-- An unknown record count gives no estimate.
SELECT * FROM ducklake.query($$
  SELECT estimated_size FROM duckdb_tables()
  WHERE database_name = 'pgducklake' AND table_name = 'upstream_null_totals' $$);
INSERT INTO upstream_null_totals VALUES (30);
SELECT count(DISTINCT ducklake.rowid()), count(*) FROM upstream_null_totals;
SELECT ducklake.rowid(), i FROM upstream_null_totals WHERE i = 30;
SELECT count(*), max(record_count), max(next_row_id) FROM ducklake.ducklake_table_stats
WHERE table_id = :null_totals_id;
SELECT count(*), min(min_value), max(max_value) FROM ducklake.ducklake_table_column_stats
WHERE table_id = :null_totals_id;
-- A missing file size is taken from the live data files.
UPDATE ducklake.ducklake_table_stats SET file_size_bytes = NULL WHERE table_id = :null_totals_id;
CALL ducklake.recycle_ddb();
INSERT INTO upstream_null_totals VALUES (40);
SELECT count(*), max(record_count), max(next_row_id),
       max(file_size_bytes) = (SELECT sum(file_size_bytes) FROM ducklake.ducklake_data_file
                               WHERE end_snapshot IS NULL AND table_id = :null_totals_id) AS size_matches
FROM ducklake.ducklake_table_stats WHERE table_id = :null_totals_id;
-- Dropping a whole data file without totals.
UPDATE ducklake.ducklake_table_stats SET file_size_bytes = NULL WHERE table_id = :null_totals_id;
CALL ducklake.recycle_ddb();
DELETE FROM upstream_null_totals WHERE i = 40;
SELECT array_agg(i ORDER BY i) FROM upstream_null_totals;
SELECT count(*), max(record_count), max(next_row_id),
       max(file_size_bytes) = (SELECT sum(file_size_bytes) FROM ducklake.ducklake_data_file
                               WHERE end_snapshot IS NULL AND table_id = :null_totals_id) AS size_matches
FROM ducklake.ducklake_table_stats WHERE table_id = :null_totals_id;
-- An unknown count never makes the bounds exact, even after an update kept the row ids.
CREATE TABLE upstream_null_totals_v (i integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_null_totals_v'::regclass);
INSERT INTO upstream_null_totals_v VALUES (10), (11);
UPDATE upstream_null_totals_v SET i = 20 WHERE i = 10;
UPDATE ducklake.ducklake_table_stats SET record_count = NULL
WHERE table_id = (SELECT table_id FROM ducklake.ducklake_table
                  WHERE table_name = 'upstream_null_totals_v' AND end_snapshot IS NULL);
CALL ducklake.recycle_ddb();
SELECT min(i), max(i) FROM upstream_null_totals_v;
INSERT INTO upstream_null_totals_v VALUES (15);
SELECT min(i), max(i) FROM upstream_null_totals_v;
DELETE FROM upstream_null_totals_v;
SELECT min(i), max(i) FROM upstream_null_totals_v;
DROP TABLE upstream_null_totals;
DROP TABLE upstream_null_totals_v;
