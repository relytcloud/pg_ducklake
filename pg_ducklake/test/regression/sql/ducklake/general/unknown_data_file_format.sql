-- Upstream: test/sql/general/unknown_data_file_format.test
-- A data file of a format this DuckLake cannot read is refused instead of being read as Parquet.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_unknown_format (id integer) USING ducklake;
SELECT max(snapshot_id) AS before_insert FROM ducklake.ducklake_snapshot \gset
INSERT INTO upstream_unknown_format VALUES (1), (2);
SELECT max(snapshot_id) AS after_insert FROM ducklake.ducklake_snapshot \gset
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_unknown_format' AND end_snapshot IS NULL \gset

UPDATE ducklake.ducklake_data_file SET file_format = 'foo' WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
\set VERBOSITY sqlstate
SELECT * FROM upstream_unknown_format;
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.table_insertions('upstream_unknown_format'::regclass, :before_insert, :after_insert);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;

UPDATE ducklake.ducklake_data_file SET file_format = 'parquet' WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_unknown_format ORDER BY id;
DROP TABLE upstream_unknown_format;
