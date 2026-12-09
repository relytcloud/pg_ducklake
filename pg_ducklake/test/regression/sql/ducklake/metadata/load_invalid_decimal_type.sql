-- Upstream: test/sql/metadata/load_invalid_decimal_type.test
-- The catalog is reloaded with recycle_ddb(); the column type is restored before the test ends.
CREATE TABLE upstream_load_invalid_decimal (d numeric(10, 2)) USING ducklake;
SELECT table_id AS tid FROM ducklake.ducklake_table WHERE table_name = 'upstream_load_invalid_decimal' AND end_snapshot IS NULL \gset
UPDATE ducklake.ducklake_column SET column_type = 'decimal(999999,1)' WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_load_invalid_decimal;
UPDATE ducklake.ducklake_column SET column_type = 'decimal(0,0)' WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_load_invalid_decimal;
UPDATE ducklake.ducklake_column SET column_type = 'decimal(39,0)' WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_load_invalid_decimal;
UPDATE ducklake.ducklake_column SET column_type = 'decimal(10,11)' WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_load_invalid_decimal;
UPDATE ducklake.ducklake_column SET column_type = 'decimal(a,1)' WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_load_invalid_decimal;
UPDATE ducklake.ducklake_column SET column_type = 'decimal(10,b)' WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_load_invalid_decimal;
UPDATE ducklake.ducklake_column SET column_type = 'decimal(99999999999999999999999,1)' WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_load_invalid_decimal;
-- the maximum width is accepted
UPDATE ducklake.ducklake_column SET column_type = 'decimal(38,38)' WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
SELECT * FROM ducklake.query($$ SELECT column_type FROM (DESCRIBE pgducklake.public.upstream_load_invalid_decimal) $$);
UPDATE ducklake.ducklake_column SET column_type = 'decimal(10,2)' WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_load_invalid_decimal;
DROP TABLE upstream_load_invalid_decimal;
