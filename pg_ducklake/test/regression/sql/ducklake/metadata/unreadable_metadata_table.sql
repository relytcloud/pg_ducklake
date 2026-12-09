-- Upstream: test/sql/metadata/unreadable_metadata_table.test
-- Only the load failure is ported: the probe failure needs a hand-built metadata database to attach.
-- The column is renamed back before the test ends.
CREATE TABLE upstream_unreadable_metadata (i integer) USING ducklake;
ALTER TABLE ducklake.ducklake_metadata RENAME COLUMN value TO renamed_value;
CALL ducklake.recycle_ddb();
-- neither the current nor the v0.1 layout can be read
SELECT * FROM upstream_unreadable_metadata;
ALTER TABLE ducklake.ducklake_metadata RENAME COLUMN renamed_value TO value;
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_unreadable_metadata;
DROP TABLE upstream_unreadable_metadata;
