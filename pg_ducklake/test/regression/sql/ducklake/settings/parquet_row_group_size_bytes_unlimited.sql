-- Upstream: test/sql/settings/parquet_row_group_size_bytes_unlimited.test
-- An unlimited parquet_row_group_size_bytes is rejected when it is set.
-- Skip: CREATE TABLE ... WITH (parquet_row_group_size_bytes) has no PostgreSQL spelling.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CALL ducklake.set_option('parquet_row_group_size_bytes', '-1');
CALL ducklake.set_option('parquet_row_group_size_bytes', 'none');
CREATE TABLE upstream_prgsbu_t USING ducklake AS SELECT i FROM generate_series(0, 999) AS g(i);
CALL ducklake.set_option('parquet_row_group_size_bytes', '-1', 'upstream_prgsbu_t'::regclass);
SELECT count(*) FROM ducklake.options()
WHERE option_name = 'parquet_row_group_size_bytes' AND (scope = 'GLOBAL' OR scope_entry = 'public.upstream_prgsbu_t');
INSERT INTO upstream_prgsbu_t SELECT i FROM generate_series(0, 999) AS g(i);
SELECT count(*) FROM upstream_prgsbu_t;
DROP TABLE upstream_prgsbu_t;
