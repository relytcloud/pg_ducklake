-- Upstream: test/sql/add_files/add_files_foreign_field_ids.test
-- Skip: the nested STRUCT field-id case needs a column type without PostgreSQL DDL.
-- Files with field ids from another writer, such as Iceberg, are added by column name.
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_foreign_ids
\! mkdir -p /tmp/pg_ducklake_testdata/upstream_add_foreign_ids

-- the field ids an Iceberg table has after dropping its column 2 and adding columns 4 and 5
CREATE TABLE upstream_add_foreign_ids (a integer, b text, c integer) USING ducklake;
SELECT ducklake.raw_query($$
  COPY (SELECT 1 AS a, 'x' AS b, 10 AS c) TO '/tmp/pg_ducklake_testdata/upstream_add_foreign_ids/evolved.parquet'
  (FIELD_IDS {a: 1, b: 4, c: 5}) $$);
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_foreign_ids',
    '/tmp/pg_ducklake_testdata/upstream_add_foreign_ids/evolved.parquet', schema => 'public') $$);
SELECT a, b, c FROM upstream_add_foreign_ids;
SELECT min(c), max(b) FROM upstream_add_foreign_ids WHERE c > 5;

-- a field id of a dropped column under another name is not that column
CREATE TABLE upstream_add_foreign_ids_d (a integer, b text, c integer, e integer) USING ducklake;
ALTER TABLE upstream_add_foreign_ids_d DROP COLUMN e;
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_foreign_ids_d',
    '/tmp/pg_ducklake_testdata/upstream_add_foreign_ids/evolved.parquet', schema => 'public') $$);
SELECT a, b, c FROM upstream_add_foreign_ids_d;

-- a field id this table gave a dropped column of the same name is still refused
CREATE TABLE upstream_add_foreign_ids_r (a integer, b text) USING ducklake;
ALTER TABLE upstream_add_foreign_ids_r DROP COLUMN b;
ALTER TABLE upstream_add_foreign_ids_r ADD COLUMN b text;
SELECT ducklake.raw_query($$
  COPY (SELECT 3 AS a, 'z' AS b) TO '/tmp/pg_ducklake_testdata/upstream_add_foreign_ids/stale.parquet' (FIELD_IDS {a: 1, b: 2}) $$);
\set VERBOSITY sqlstate
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_foreign_ids_r',
    '/tmp/pg_ducklake_testdata/upstream_add_foreign_ids/stale.parquet', schema => 'public') $$);
SELECT :'LAST_ERROR_MESSAGE' LIKE '%field ID 2 is not a live field%' AS stale_field_id_refused;
\set VERBOSITY default
SELECT count(*) FROM upstream_add_foreign_ids_r;

-- also for a column added and dropped in the transaction
CREATE TABLE upstream_add_foreign_ids_tx (a integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_add_foreign_ids_tx'::regclass);
SELECT o.value || s.path || t.path AS table_dir
FROM ducklake.options() o, ducklake.ducklake_table t JOIN ducklake.ducklake_schema s USING (schema_id)
WHERE o.option_name = 'data_path' AND t.table_name = 'upstream_add_foreign_ids_tx' AND t.end_snapshot IS NULL \gset
BEGIN;
ALTER TABLE upstream_add_foreign_ids_tx ADD COLUMN b integer;
INSERT INTO upstream_add_foreign_ids_tx VALUES (1, 99);
SELECT ducklake.raw_query(format(
  'COPY (SELECT content FROM read_blob(%L)) TO ''/tmp/pg_ducklake_testdata/upstream_add_foreign_ids/stale_tx.parquet'' (FORMAT BLOB)',
  :'table_dir' || '*.parquet'));
ALTER TABLE upstream_add_foreign_ids_tx DROP COLUMN b;
ALTER TABLE upstream_add_foreign_ids_tx ADD COLUMN b integer;
\set VERBOSITY sqlstate
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_foreign_ids_tx',
    '/tmp/pg_ducklake_testdata/upstream_add_foreign_ids/stale_tx.parquet', schema => 'public') $$);
ROLLBACK;
SELECT :'LAST_ERROR_MESSAGE' LIKE '%field ID 2 is not a live field%' AS stale_field_id_refused;
\set VERBOSITY default

-- the field ids of the row lineage columns are refused also in a file of another writer
CREATE TABLE upstream_add_foreign_ids_ice (a bigint) USING ducklake;
SELECT ducklake.raw_query($$
  COPY (SELECT 1::BIGINT AS a, 100::BIGINT AS _row_id) TO '/tmp/pg_ducklake_testdata/upstream_add_foreign_ids/row_id.parquet'
  (FIELD_IDS {a: 7, _row_id: 2147483540}) $$);
\set VERBOSITY sqlstate
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_foreign_ids_ice',
    '/tmp/pg_ducklake_testdata/upstream_add_foreign_ids/row_id.parquet', schema => 'public', ignore_extra_columns => true) $$);
SELECT :'LAST_ERROR_MESSAGE' LIKE '%field ID 2147483540 is not a live field%' AS row_id_field_refused;
\set VERBOSITY default
-- a file with DuckLake's internal columns was written by DuckLake, so its ids are checked
SELECT ducklake.raw_query($$
  COPY (SELECT 1::BIGINT AS a, 100::BIGINT AS _ducklake_internal_row_id)
  TO '/tmp/pg_ducklake_testdata/upstream_add_foreign_ids/internal_row_id.parquet'
  (FIELD_IDS {a: 7, _ducklake_internal_row_id: 2147483540}) $$);
\set VERBOSITY sqlstate
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_foreign_ids_ice',
    '/tmp/pg_ducklake_testdata/upstream_add_foreign_ids/internal_row_id.parquet', schema => 'public', ignore_extra_columns => true) $$);
SELECT :'LAST_ERROR_MESSAGE' LIKE '%field ID 7 is not a live field%' AS internal_file_ids_checked;
\set VERBOSITY default

DROP TABLE upstream_add_foreign_ids, upstream_add_foreign_ids_d, upstream_add_foreign_ids_r,
    upstream_add_foreign_ids_tx, upstream_add_foreign_ids_ice;
DELETE FROM ducklake.ducklake_metadata
WHERE key = 'data_inlining_row_limit' AND scope = 'table';
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_foreign_ids
