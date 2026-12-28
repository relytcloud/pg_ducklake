-- Upstream: test/sql/data_inlining/data_inlining_variant_sql_rollback.test
CALL ducklake.set_option('data_inlining_row_limit', 100);
CREATE TABLE upstream_variant_rollback (id integer, v ducklake.variant, s text, j json) USING ducklake;
SELECT ducklake.raw_query($$
  INSERT INTO pgducklake.public.upstream_variant_rollback VALUES (0, 42::TINYINT, 'a' || chr(0) || '\x41', '{"a": 1}')
$$);
SELECT max(snapshot_id) AS before_failure FROM ducklake.ducklake_snapshot \gset
BEGIN;
CREATE TABLE upstream_variant_failed (v ducklake.variant) USING ducklake;
SELECT ducklake.raw_query($$INSERT INTO pgducklake.public.upstream_variant_failed VALUES (INTERVAL '1 day')$$);
UPDATE upstream_variant_rollback SET v = 'discarded';
COMMIT;
ROLLBACK;
SELECT max(snapshot_id) = :before_failure AS snapshot_unchanged FROM ducklake.ducklake_snapshot;
SELECT count(*) AS failed_tables FROM ducklake.ducklake_table WHERE table_name = 'upstream_variant_failed';
SELECT to_regclass('upstream_variant_failed') IS NULL AS failed_table_absent;
SELECT * FROM ducklake.query($$
  SELECT rowid, v::VARCHAR AS v, variant_typeof(v) AS variant_type FROM pgducklake.public.upstream_variant_rollback
$$);
-- Mix preserved and newly allocated row IDs in one commit after the failed INSERT.
BEGIN;
SELECT ducklake.raw_query($$UPDATE pgducklake.public.upstream_variant_rollback SET v = 1.5::FLOAT$$);
SELECT ducklake.raw_query($$INSERT INTO pgducklake.public.upstream_variant_rollback VALUES (1, 7::SMALLINT, NULL, NULL)$$);
COMMIT;
SELECT * FROM ducklake.query($$
  SELECT rowid, id, v::VARCHAR AS v, variant_typeof(v) AS variant_type, hex(s) AS s, j
  FROM pgducklake.public.upstream_variant_rollback ORDER BY id
$$);
-- Rolled-back metadata table names can be reused with a different schema.
CREATE TABLE upstream_variant_failed (id integer, v ducklake.variant, s text) USING ducklake;
SELECT ducklake.raw_query($$
  INSERT INTO pgducklake.public.upstream_variant_failed VALUES (99, 3.5::FLOAT, 'new schema')
$$);
SELECT * FROM ducklake.query($$
  SELECT rowid, id, v::VARCHAR AS v, s FROM pgducklake.public.upstream_variant_failed
$$);
SELECT count(*) AS data_files FROM ducklake.list_files('upstream_variant_failed'::regclass);
DROP TABLE upstream_variant_failed;
DROP TABLE upstream_variant_rollback;
CALL ducklake.set_option('data_inlining_row_limit', 0);
