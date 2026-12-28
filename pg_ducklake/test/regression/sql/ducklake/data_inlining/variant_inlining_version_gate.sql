-- Upstream: test/sql/data_inlining/variant_inlining_version_gate.test
-- A pg_ducklake catalog is always in the 1.1 format, so VARIANT rows are inlined as Parquet Variant blobs.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_variant_gate (id integer, v ducklake.variant) USING ducklake;
INSERT INTO upstream_variant_gate SELECT 1, '42'::ducklake.variant;
SELECT id, v FROM upstream_variant_gate;
SELECT * FROM ducklake.query($$
  SELECT id, v::VARCHAR AS v, variant_typeof(v) AS variant_type FROM pgducklake.public.upstream_variant_gate
$$);
SELECT count(*) AS data_files FROM ducklake.list_files('upstream_variant_gate'::regclass);
DROP TABLE upstream_variant_gate;
CALL ducklake.set_option('data_inlining_row_limit', 0);
