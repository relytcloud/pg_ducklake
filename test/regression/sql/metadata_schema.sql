-- ducklake.metadata_schema chooses the schema of the ducklake_* metadata tables
-- at CREATE EXTENSION. Runs in its own database.
-- The context of an error raised by the extension script differs between PostgreSQL versions.
\set SHOW_CONTEXT never
SELECT ducklake.metadata_schema();
SELECT current_database() AS main_db \gset

CREATE DATABASE metadata_schema_test;
\c metadata_schema_test

-- The schema must be new, or hold a DuckLake catalog
CREATE SCHEMA taken;
SET ducklake.metadata_schema = 'taken';
CREATE EXTENSION pg_ducklake;
SET ducklake.metadata_schema = '';
CREATE EXTENSION pg_ducklake;

-- Another DuckLake catalog in the same database is left alone
CREATE TABLE taken.ducklake_metadata (key text, value text);

SET ducklake.metadata_schema = 'My "Lake"';
CREATE EXTENSION pg_ducklake;
SELECT ducklake.metadata_schema();
SELECT n.nspname, count(*) > 20 AS has_metadata_tables
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relname LIKE 'ducklake\_%' AND c.relkind = 'r' AND n.nspname != 'taken'
GROUP BY 1;

-- The setting has no effect after CREATE EXTENSION
SET ducklake.metadata_schema = 'taken';
SELECT ducklake.metadata_schema();
\c
SHOW ducklake.metadata_schema;
SELECT ducklake.metadata_schema();

-- Writes, inlined and flushed
CALL ducklake.set_option('data_inlining_row_limit', 100);
CREATE TABLE t (id int, val text) USING ducklake;
INSERT INTO t VALUES (1, 'one'), (2, 'two');
INSERT INTO t VALUES (3, 'three');
PREPARE ins(int[], text[]) AS INSERT INTO t SELECT unnest($1), unnest($2);
EXECUTE ins(ARRAY[4, 5], ARRAY['four', 'five']);
INSERT INTO t VALUES (6, 'six');
BEGIN;
INSERT INTO t SELECT 7, 'seven';
COMMIT;
UPDATE t SET val = 'TWO' WHERE id = 2;
DELETE FROM t WHERE id = 1;
SELECT * FROM t ORDER BY id;
SELECT count(*) > 0 AS inlined FROM "My ""Lake""".ducklake_inlined_data_tables;
SELECT * FROM ducklake.flush_inlined_data('t'::regclass);
SELECT * FROM t ORDER BY id;

-- Partition and sort keys
CALL ducklake.set_partition('t'::regclass, 'bucket(4, id)');
SELECT * FROM ducklake.get_partition('t'::regclass);
CALL ducklake.set_sort('t'::regclass, 'val DESC');
SELECT * FROM ducklake.get_sort('t'::regclass);
INSERT INTO t VALUES (8, 'eight');
DELETE FROM t WHERE id = 8;
SELECT * FROM ducklake.flush_inlined_data('t'::regclass);
ALTER TABLE t ADD COLUMN extra int DEFAULT 1;
SELECT * FROM t ORDER BY id;

-- Volatile buffer
CREATE TABLE vb (id int) USING ducklake WITH (ducklake.volatile_buffer = true);
INSERT INTO vb VALUES (1), (2);
CALL ducklake.flush_volatile_buffer('vb');
COPY vb FROM STDIN;
3
\.
CALL ducklake.flush_volatile_buffer('vb');
INSERT INTO vb VALUES (4);
CALL ducklake.flush_volatile_buffer('vb');
DELETE FROM vb WHERE id <= 2;
-- Compaction leaves a file with buffered deletes alone
SELECT * FROM ducklake.merge_adjacent_files('vb'::regclass);
CALL ducklake.flush_volatile_buffer('vb');
SELECT * FROM ducklake.rewrite_data_files('vb'::regclass);
SELECT * FROM ducklake.merge_adjacent_files('vb'::regclass);
SELECT * FROM vb ORDER BY id;

-- The triggers are on the tables of this schema
SELECT tgrelid::regclass, tgname, tgdeferrable, tginitdeferred FROM pg_trigger
WHERE NOT tgisinternal ORDER BY tgname;

-- Freeze copies the metadata out of the custom schema
\! rm -f /tmp/test_metadata_schema.ducklake
CALL ducklake.freeze('/tmp/test_metadata_schema.ducklake');
\! rm -f /tmp/test_metadata_schema.ducklake

-- Reverse sync of a table created by another DuckLake client
SELECT max(snapshot_id) + 1 AS snap, max(next_catalog_id) AS cat, max(next_file_id) AS file, max(schema_version) + 1 AS sv
FROM "My ""Lake""".ducklake_snapshot \gset
BEGIN;
INSERT INTO "My ""Lake""".ducklake_snapshot VALUES (:snap, now(), :sv, :cat + 1, :file);
INSERT INTO "My ""Lake""".ducklake_table
  (table_id, table_uuid, begin_snapshot, schema_id, table_name, path, path_is_relative)
SELECT :cat, gen_random_uuid(), :snap, schema_id, 'ext_table', 'ext_table/', true
FROM "My ""Lake""".ducklake_schema WHERE schema_name = 'public' AND end_snapshot IS NULL;
INSERT INTO "My ""Lake""".ducklake_column
  (column_id, begin_snapshot, table_id, column_order, column_name, column_type, nulls_allowed)
VALUES (1, :snap, :cat, 0, 'a', 'int32', true);
COMMIT;
SELECT attname, atttypid::regtype FROM pg_attribute WHERE attrelid = 'ext_table'::regclass AND attnum > 0;

-- The predefined roles can use the lake
CREATE USER metadata_schema_admin IN ROLE ducklake_superuser, pg_read_server_files, pg_write_server_files;
GRANT CREATE ON SCHEMA public TO metadata_schema_admin;
SET ROLE metadata_schema_admin;
CREATE TABLE admin_t (a int) USING ducklake;
INSERT INTO admin_t VALUES (1);
SELECT * FROM admin_t;
DROP TABLE admin_t;
RESET ROLE;
DROP OWNED BY metadata_schema_admin;
DROP USER metadata_schema_admin;

DROP TABLE t, vb, ext_table;

-- DROP EXTENSION takes the schema with it; the same session can choose another
SET client_min_messages = warning;
DROP EXTENSION pg_ducklake CASCADE;
RESET client_min_messages;
SELECT nspname FROM pg_namespace WHERE nspname IN ('ducklake', 'My "Lake"');
SET ducklake.metadata_schema = 'Lake2';
CREATE EXTENSION pg_ducklake;
SELECT ducklake.metadata_schema();
CREATE TABLE t2 (a int) USING ducklake;
INSERT INTO t2 VALUES (1);
SELECT * FROM t2;
DROP TABLE t2;

\c :main_db
DROP DATABASE metadata_schema_test WITH (FORCE);
