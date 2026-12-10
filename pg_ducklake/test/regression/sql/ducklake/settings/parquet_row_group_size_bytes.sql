-- Upstream: test/sql/settings/parquet_row_group_size_bytes.test
-- Skip: PostgreSQL exposes no Parquet row-group metadata API, so the upstream >10 physical row-group invariant is unobservable.

CALL ducklake.set_option('parquet_row_group_size_bytes', '10KB');
SELECT option_name, value, scope
FROM ducklake.options()
WHERE option_name = 'parquet_row_group_size_bytes' AND scope = 'GLOBAL';
-- Writes work under the default preserve_insertion_order setting.
CREATE TABLE upstream_row_group_size_bytes USING ducklake AS
SELECT i, 'hello world' || i AS str FROM generate_series(0, 9999) AS g(i);
SELECT count(*), min(i), max(i) FROM upstream_row_group_size_bytes;
DROP TABLE upstream_row_group_size_bytes;
-- Remove the injected override so later tests write with the default row-group size.
DELETE FROM ducklake.ducklake_metadata
WHERE key = 'parquet_row_group_size_bytes' AND scope IS NULL;
