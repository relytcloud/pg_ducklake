-- Upstream: test/sql/metadata/data_file_without_row_id_start.test
CREATE TABLE upstream_no_row_id_start (id integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_no_row_id_start'::regclass);
INSERT INTO upstream_no_row_id_start VALUES (1), (2);
SELECT table_id AS tid FROM ducklake.ducklake_table WHERE table_name = 'upstream_no_row_id_start' AND end_snapshot IS NULL \gset
SELECT row_id_start AS saved_row_id_start FROM ducklake.ducklake_data_file WHERE table_id = :tid \gset
UPDATE ducklake.ducklake_data_file SET row_id_start = NULL WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
-- the columns themselves can still be read
SELECT id FROM upstream_no_row_id_start ORDER BY id;
\set VERBOSITY sqlstate
SELECT ducklake.rowid(), id FROM upstream_no_row_id_start;
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%does not have row_id_start defined%' AS missing_row_id_start_error;
UPDATE ducklake.ducklake_data_file SET row_id_start = :saved_row_id_start WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
SELECT ducklake.rowid() AS rowid, id FROM upstream_no_row_id_start ORDER BY id;
DROP TABLE upstream_no_row_id_start;
