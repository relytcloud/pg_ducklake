-- Upstream: test/sql/metadata/view_load_error.test
-- The metadata table is renamed instead of dropped so that it can be put back.
CREATE TABLE upstream_view_load_error (i integer) USING ducklake;
ALTER TABLE ducklake.ducklake_view RENAME TO ducklake_view_hidden;
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_view_load_error;
ALTER TABLE ducklake.ducklake_view_hidden RENAME TO ducklake_view;
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_view_load_error;
DROP TABLE upstream_view_load_error;
