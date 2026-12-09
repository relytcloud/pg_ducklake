-- Upstream: test/sql/metadata/load_bare_decimal_upper.test
-- The catalog is reloaded with recycle_ddb(); the column type is restored before the test ends.
CREATE TABLE upstream_load_bare_decimal_upper (d numeric(10, 2)) USING ducklake;
SELECT table_id AS tid FROM ducklake.ducklake_table WHERE table_name = 'upstream_load_bare_decimal_upper' AND end_snapshot IS NULL \gset
UPDATE ducklake.ducklake_column SET column_type = 'DECIMAL' WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_load_bare_decimal_upper;
UPDATE ducklake.ducklake_column SET column_type = 'decimal(10,2)' WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_load_bare_decimal_upper;
DROP TABLE upstream_load_bare_decimal_upper;
