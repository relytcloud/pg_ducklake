-- Upstream: test/sql/catalog/nested_schema/schema_path_v10_compat.test
-- Upstream pins DUCKLAKE_VERSION '1.0', where a schema argument is a single literal identifier. pg_ducklake
-- cannot create a 1.0 catalog here; on 1.1 a literal dotted name stays reachable, bare or quoted.

CREATE SCHEMA "upstream_p.q";
CREATE TABLE "upstream_p.q".t (i integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, '"upstream_p.q".t'::regclass);
SELECT max(r['snapshot_id']::bigint) AS vcreate FROM ducklake.snapshots() AS r \gset
INSERT INTO "upstream_p.q".t VALUES (1), (2);
SELECT max(r['snapshot_id']::bigint) AS vinsert FROM ducklake.snapshots() AS r \gset

SELECT count(*) FROM ducklake.table_insertions('upstream_p.q', 't', :vcreate, :vinsert);
SELECT count(*) FROM ducklake.table_insertions('"upstream_p.q".t'::regclass, :vcreate, :vinsert);
SELECT r['schema_name']::text AS schema_name, r['table_name']::text AS table_name,
       r['rows_flushed']::bigint AS rows_flushed
FROM ducklake.flush_inlined_data('upstream_p.q', 't') AS r;
SELECT count(*) FROM ducklake.list_files('upstream_p.q', 't');
CALL ducklake.set_option('parquet_compression', 'zstd', '"upstream_p.q"'::regnamespace);
SELECT scope, scope_entry FROM ducklake.options() WHERE option_name = 'parquet_compression' AND scope = 'SCHEMA';

-- on 1.1 the argument is a schema path and the quoted spelling names the same schema
SELECT count(*) FROM ducklake.list_files('"upstream_p.q"', 't');

-- a bare name containing a quote character still resolves
CREATE SCHEMA "upstream_q""s";
CREATE TABLE "upstream_q""s".t (i integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, '"upstream_q""s".t'::regclass);
INSERT INTO "upstream_q""s".t VALUES (5);
SELECT r['schema_name']::text AS schema_name, r['table_name']::text AS table_name,
       r['rows_flushed']::bigint AS rows_flushed
FROM ducklake.flush_inlined_data('upstream_q"s', 't') AS r;

-- snapshot display uses SQL identifier quoting for literal names
CREATE SCHEMA "upstream My Schema";
CREATE TABLE "upstream My Schema".t (i integer) USING ducklake;
CREATE SCHEMA "select";
CREATE TABLE "select".upstream_select_t (i integer) USING ducklake;
SELECT * FROM ducklake.query($$
  SELECT DISTINCT s FROM (
    SELECT unnest(map_extract(changes, 'schemas_created')[1]) AS s FROM pgducklake.snapshots())
  WHERE s IN ('"upstream My Schema"', '"upstream_p.q"', '"upstream_q""s"', '"select"') ORDER BY s
$$);

DROP SCHEMA "upstream_p.q" CASCADE;
DROP SCHEMA "upstream_q""s" CASCADE;
DROP SCHEMA "upstream My Schema" CASCADE;
DROP SCHEMA "select" CASCADE;
DELETE FROM ducklake.ducklake_metadata
WHERE key IN ('data_inlining_row_limit', 'parquet_compression') AND scope IN ('table', 'schema');
