-- Upstream: test/sql/metadata/load_decimal_numeric_prefix.test
-- The catalog is reloaded with recycle_ddb(); the column type is restored before the test ends.
CREATE TABLE upstream_load_decimal_prefix (d numeric(10, 2)) USING ducklake;
SELECT table_id AS tid FROM ducklake.ducklake_table WHERE table_name = 'upstream_load_decimal_prefix' AND end_snapshot IS NULL \gset
UPDATE ducklake.ducklake_column SET column_type = 'decimal(10x,2)' WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_load_decimal_prefix;
UPDATE ducklake.ducklake_column SET column_type = 'decimal(10,2x)' WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_load_decimal_prefix;
UPDATE ducklake.ducklake_column SET column_type = 'decimal(-1,0)' WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_load_decimal_prefix;
UPDATE ducklake.ducklake_column SET column_type = 'decimal(-18446744073709551615,0)' WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_load_decimal_prefix;
UPDATE ducklake.ducklake_column SET column_type = 'decimal(10,2)' WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_load_decimal_prefix;
DROP TABLE upstream_load_decimal_prefix;
