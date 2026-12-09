-- Upstream: test/sql/add_files/add_files_type_check_variant.test
-- Skip: the STRUCT-typed table that accepts the variant-shaped file has no PostgreSQL DDL.
-- Adding files with VARIANT columns.
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_variant
\! mkdir -p /tmp/pg_ducklake_testdata/upstream_add_variant

SELECT ducklake.raw_query($$
  COPY (SELECT 1::BIGINT AS id, {'host': 'h1', 'n': 1}::VARIANT AS attrs) TO '/tmp/pg_ducklake_testdata/upstream_add_variant/variant.parquet' $$);
CREATE TABLE upstream_add_variant (id bigint, attrs ducklake.variant) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_add_variant'::regclass);
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_variant',
    '/tmp/pg_ducklake_testdata/upstream_add_variant/variant.parquet', schema => 'public') $$);
SELECT * FROM ducklake.query($$
  SELECT id, attrs.host::VARCHAR AS host, attrs.n::INTEGER AS n, typeof(attrs) AS type
  FROM pgducklake.public.upstream_add_variant $$);

-- a struct with the same fields is not a VARIANT
SELECT ducklake.raw_query($$
  COPY (SELECT {'metadata': '\x01\x00\x00'::BLOB, 'value': '\x0c\x01'::BLOB} AS attrs)
  TO '/tmp/pg_ducklake_testdata/upstream_add_variant/variant_shape.parquet' $$);
\set VERBOSITY sqlstate
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_variant',
    '/tmp/pg_ducklake_testdata/upstream_add_variant/variant_shape.parquet', schema => 'public', allow_missing => true) $$);
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Expected VARIANT, found type STRUCT%' AS struct_as_variant_rejected;
\set VERBOSITY default

-- the table stats of the VARIANT column cover the values of an added file
CREATE TABLE upstream_add_variant_stats (v ducklake.variant) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_add_variant_stats'::regclass);
SELECT ducklake.raw_query($$
  INSERT INTO pgducklake.public.upstream_add_variant_stats VALUES ({'n': 1}::VARIANT) $$);
SELECT ducklake.raw_query($$
  COPY (SELECT {'n': 100}::VARIANT AS v) TO '/tmp/pg_ducklake_testdata/upstream_add_variant/variant_stats.parquet' $$);
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_variant_stats',
    '/tmp/pg_ducklake_testdata/upstream_add_variant/variant_stats.parquet', schema => 'public') $$);
SELECT * FROM ducklake.query($$
  SELECT count(*) AS matching FROM pgducklake.public.upstream_add_variant_stats WHERE v.n::INTEGER = 100 $$);

-- NULL values are checked against a NOT NULL constraint
SELECT ducklake.raw_query($$
  COPY (SELECT * FROM (VALUES (NULL::VARIANT), (42::VARIANT)) t(v)) TO '/tmp/pg_ducklake_testdata/upstream_add_variant/variant_null.parquet' $$);
CREATE TABLE upstream_add_variant_not_null (v ducklake.variant NOT NULL) USING ducklake;
\set VERBOSITY sqlstate
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_variant_not_null',
    '/tmp/pg_ducklake_testdata/upstream_add_variant/variant_null.parquet', schema => 'public') $$);
SELECT :'LAST_ERROR_MESSAGE' LIKE '%NOT NULL constraint failed%' AS null_variant_rejected;
\set VERBOSITY default
SELECT count(*) FROM upstream_add_variant_not_null;

DROP TABLE upstream_add_variant, upstream_add_variant_stats, upstream_add_variant_not_null;
DELETE FROM ducklake.ducklake_metadata
WHERE key = 'data_inlining_row_limit' AND scope = 'table';
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_variant
