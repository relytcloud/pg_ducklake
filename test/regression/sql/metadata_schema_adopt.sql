-- CREATE EXTENSION uses the catalog that ducklake.metadata_schema already holds.
-- The context of an error raised by the extension script differs between PostgreSQL versions.
\set SHOW_CONTEXT never
\! rm -rf /tmp/test_metadata_schema_adopt
SELECT current_database() AS main_db \gset
CREATE DATABASE metadata_schema_adopt_test;

-- Another client creates a catalog in the older format
SELECT ducklake.raw_query($$
ATTACH 'postgres:dbname=metadata_schema_adopt_test' AS client
  (TYPE DUCKLAKE, METADATA_SCHEMA 'lake', DATA_PATH '/tmp/test_metadata_schema_adopt', DUCKLAKE_VERSION '1.0')$$);
SELECT ducklake.raw_query($$
CREATE TABLE client.main.items (id INTEGER NOT NULL, name VARCHAR, tags INTEGER[], price DECIMAL(10,2))$$);
SELECT ducklake.raw_query($$INSERT INTO client.main.items VALUES (1, 'one', [1, 2], 1.5), (2, 'two', NULL, 2.5)$$);
SELECT ducklake.raw_query($$CREATE TABLE client.main."Old Name" AS SELECT range AS i FROM range(1000)$$);
SELECT ducklake.raw_query($$ALTER TABLE client.main."Old Name" RENAME TO "New Name"$$);
SELECT ducklake.raw_query($$ALTER TABLE client.main."New Name" SET SORTED BY (i DESC)$$);
SELECT ducklake.raw_query($$CREATE TABLE client.main.not_indexable (t TIME)$$);
SELECT ducklake.raw_query($$ALTER TABLE client.main.not_indexable SET SORTED BY (t ASC)$$);
SELECT ducklake.raw_query($$CREATE TABLE client.main.dropped (i INTEGER)$$);
SELECT ducklake.raw_query($$DROP TABLE client.main.dropped$$);
SELECT ducklake.raw_query($$DETACH client$$);

\c metadata_schema_adopt_test
CREATE TABLE lake.ducklake (i int);
SET ducklake.metadata_schema = 'lake';

-- A name clash fails, and the same session can try again
CREATE SCHEMA main;
CREATE TABLE main.items (id int);
CREATE EXTENSION pg_ducklake;
DROP TABLE main.items;
CREATE EXTENSION pg_ducklake;

SELECT ducklake.metadata_schema();
SELECT value FROM lake.ducklake_metadata WHERE key = 'version';
SELECT c.relname, a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull
FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid
WHERE c.relnamespace = 'main'::regnamespace AND c.relkind = 'r' AND a.attnum > 0
ORDER BY c.relname, a.attnum;
SELECT * FROM ducklake.get_sort('main."New Name"');
SELECT count(*) FROM pg_index WHERE indrelid = 'main."New Name"'::regclass;

SELECT * FROM main.items ORDER BY id;
SELECT count(*), sum(i) FROM main."New Name";
INSERT INTO main.items VALUES (3, 'three', ARRAY[3], 3.5);
UPDATE main.items SET name = 'TWO' WHERE id = 2;
DELETE FROM main.items WHERE id = 1;
SELECT * FROM main.items ORDER BY id;
CREATE TABLE created_here (i int) USING ducklake;
INSERT INTO created_here VALUES (1);
DROP TABLE main."New Name";

-- Nothing in the catalog belongs to the extension
SELECT count(*) FROM pg_depend d JOIN pg_class c ON c.oid = d.objid
WHERE d.classid = 'pg_class'::regclass AND d.deptype = 'e'
  AND c.relnamespace IN ('lake'::regnamespace, 'main'::regnamespace);

-- Only the metadata tables are granted to the predefined roles
SELECT has_table_privilege('ducklake_reader', 'lake.ducklake_table', 'SELECT') AS metadata,
       has_table_privilege('ducklake_reader', 'lake.ducklake', 'SELECT') AS other;

-- DROP EXTENSION keeps the catalog, and a new extension does not pick it up by itself
SET client_min_messages = warning;
DROP EXTENSION pg_ducklake CASCADE;
SET ducklake.metadata_schema = 'fresh';
CREATE EXTENSION pg_ducklake;
SELECT ducklake.metadata_schema();
SELECT to_regclass('main.items') IS NULL AS not_in_fresh;
DROP EXTENSION pg_ducklake CASCADE;
SET ducklake.metadata_schema = 'lake';
CREATE EXTENSION pg_ducklake;
RESET client_min_messages;
SELECT * FROM main.items ORDER BY id;
SELECT * FROM created_here;
SELECT to_regclass('main."New Name"') IS NULL AS dropped;

-- The other client keeps working
\c :main_db
SELECT ducklake.raw_query($$
ATTACH 'postgres:dbname=metadata_schema_adopt_test' AS client (TYPE DUCKLAKE, METADATA_SCHEMA 'lake')$$);
SELECT ducklake.raw_query($$INSERT INTO client.main.items (id, name) VALUES (4, 'four')$$);
SELECT ducklake.raw_query($$CREATE TABLE client.main.later AS SELECT 5 AS id$$);
SELECT ducklake.raw_query($$DETACH client$$);
\c metadata_schema_adopt_test
SELECT id, name FROM main.items ORDER BY id;
SELECT * FROM main.later;

-- A foreign server has to name a schema other than ducklake
CREATE SERVER no_schema FOREIGN DATA WRAPPER ducklake_fdw
    OPTIONS (connection_string 'dbname=metadata_schema_adopt_test');
CREATE FOREIGN TABLE f () SERVER no_schema OPTIONS (schema_name 'main', table_name 'items');
CREATE SERVER with_schema FOREIGN DATA WRAPPER ducklake_fdw
    OPTIONS (connection_string 'dbname=metadata_schema_adopt_test', metadata_schema 'lake');
CREATE FOREIGN TABLE f () SERVER with_schema OPTIONS (schema_name 'main', table_name 'items');
SELECT id, name FROM f ORDER BY id;

\c :main_db
DROP DATABASE metadata_schema_adopt_test WITH (FORCE);
\! rm -rf /tmp/test_metadata_schema_adopt
