-- Upstream: test/sql/retry/commit_internal_error.test
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_commit_internal (i integer) USING ducklake;
INSERT INTO upstream_commit_internal VALUES (1), (2);
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_commit_internal' AND end_snapshot IS NULL \gset
-- stored stats below the rows of the file make dropping the file fail with an internal error
UPDATE ducklake.ducklake_table_stats SET record_count = 0 WHERE table_id = :tid;
\set VERBOSITY sqlstate
DELETE FROM upstream_commit_internal;
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Failed to commit DuckLake transaction.%Dropped DuckLake file stats exceed current table stats%' AS internal_error;
-- the internal error invalidates the DuckDB instance of this session
\c -
UPDATE ducklake.ducklake_table_stats SET record_count = 2 WHERE table_id = :tid;
SELECT count(*) FROM upstream_commit_internal;
DROP TABLE upstream_commit_internal;
