-- Upstream: test/sql/general/null_schema_and_table_paths.test
-- Schemas and tables without a stored path resolve their files from the data path.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE SCHEMA upstream_null_paths;
CREATE TABLE upstream_null_paths.t USING ducklake AS SELECT 42 AS i;
SELECT t.table_id AS tid, s.schema_id AS sid, s.path AS schema_path, t.path AS table_path
FROM ducklake.ducklake_table t JOIN ducklake.ducklake_schema s USING (schema_id)
WHERE s.schema_name = 'upstream_null_paths' AND t.table_name = 't' AND t.end_snapshot IS NULL \gset

-- drop the schema and table paths, the data file is now found from the data path
UPDATE ducklake.ducklake_data_file SET path = :'schema_path' || :'table_path' || path WHERE table_id = :tid;
UPDATE ducklake.ducklake_table SET path = NULL, path_is_relative = NULL WHERE table_id = :tid;
UPDATE ducklake.ducklake_schema SET path = NULL, path_is_relative = NULL WHERE schema_id = :sid;
CALL ducklake.recycle_ddb();

SELECT * FROM upstream_null_paths.t;
SELECT count(*) FROM ducklake.list_files('upstream_null_paths', 't') r
WHERE r['data_file']::text LIKE '%/upstream_null_paths/t/%.parquet';

DROP TABLE upstream_null_paths.t;
UPDATE ducklake.ducklake_schema SET path = :'schema_path', path_is_relative = true WHERE schema_id = :sid;
CALL ducklake.recycle_ddb();
DROP SCHEMA upstream_null_paths;
