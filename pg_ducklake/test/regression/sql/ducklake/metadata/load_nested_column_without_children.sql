-- Upstream: test/sql/metadata/load_nested_column_without_children.test
-- The catalog is reloaded with recycle_ddb() and repaired after each case.
-- Omitted: the nested STRUCT field case (no PostgreSQL spelling for STRUCT columns).
CREATE TABLE upstream_load_nested_no_children (i integer, c integer) USING ducklake;
SELECT table_id AS tid FROM ducklake.ducklake_table WHERE table_name = 'upstream_load_nested_no_children' AND end_snapshot IS NULL \gset
SELECT initial_default IS NULL AS initial_default_is_null FROM ducklake.ducklake_column WHERE table_id = :tid AND column_name = 'c';
UPDATE ducklake.ducklake_column SET column_type = 'list', initial_default = '[]' WHERE table_id = :tid AND column_name = 'c';
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_load_nested_no_children;
UPDATE ducklake.ducklake_column SET column_type = 'struct' WHERE table_id = :tid AND column_name = 'c';
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_load_nested_no_children;
UPDATE ducklake.ducklake_column SET column_type = 'map' WHERE table_id = :tid AND column_name = 'c';
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_load_nested_no_children;
UPDATE ducklake.ducklake_column SET column_type = 'int32', initial_default = NULL WHERE table_id = :tid AND column_name = 'c';
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_load_nested_no_children;
DROP TABLE upstream_load_nested_no_children;
