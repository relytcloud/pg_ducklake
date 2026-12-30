-- Server files: outside the DuckLake data directories the shared DuckDB worker
-- reads a file only for a role with pg_read_server_files and writes one only
-- for a role with pg_write_server_files. Tables stored in the data directory
-- stay usable for every DuckLake role.

\! rm -rf /tmp/pg_ducklake_test_file_access
\! mkdir -p /tmp/pg_ducklake_test_file_access

GRANT ALL ON ALL TABLES IN SCHEMA ducklake TO ducklake_superuser, ducklake_writer, ducklake_reader;
GRANT ALL ON ALL SEQUENCES IN SCHEMA ducklake TO ducklake_superuser, ducklake_writer, ducklake_reader;

CREATE USER fa_reader IN ROLE ducklake_reader;
CREATE USER fa_writer IN ROLE ducklake_writer;
CREATE USER fa_admin IN ROLE ducklake_superuser;
CREATE USER fa_files IN ROLE ducklake_superuser, pg_read_server_files, pg_write_server_files;
GRANT CREATE ON SCHEMA public TO fa_admin, fa_files;
GRANT USAGE ON FOREIGN DATA WRAPPER ducklake_fdw TO fa_admin, fa_files;

COPY (SELECT i AS a, 'row' || i AS b FROM generate_series(1, 3) i)
    TO '/tmp/pg_ducklake_test_file_access/in.csv' WITH (FORMAT csv, HEADER);

-- Rows go to Parquet files in the default data directory.
CREATE TABLE fa_local (a int, b text) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'fa_local'::regclass);
INSERT INTO fa_local SELECT i, 'row' || i FROM generate_series(1, 100) i;
GRANT SELECT ON fa_local TO ducklake_reader;
GRANT SELECT, INSERT ON fa_local TO ducklake_writer;
GRANT ALL ON fa_local TO ducklake_superuser;
GRANT ALL ON ALL TABLES IN SCHEMA ducklake TO ducklake_superuser, ducklake_writer, ducklake_reader;

-- The data directory of a database is named after its oid.
SELECT current_setting('data_directory') || '/pg_ducklake' AS shared_root \gset
SELECT :'shared_root' || '/' || oid AS database_directory FROM pg_database WHERE datname = current_database() \gset
SELECT value = :'database_directory' || '/' AS own_data_path FROM ducklake.ducklake_metadata WHERE key = 'data_path';
SELECT :'database_directory' || '/fa_inside' AS inside_path \gset
SELECT :'database_directory' || '/fa_inside.ducklake' AS inside_file \gset
-- template1 is another database.
SELECT :'shared_root' || '/1/fa_other' AS other_database_path \gset
SELECT :'shared_root' || '/fa_shared' AS shared_root_path \gset

-- ============================================================
-- 1. Reader without file roles
-- ============================================================
SET ROLE fa_reader;

SELECT count(*), sum(a) FROM fa_local;

SELECT count(*) FROM ducklake.read_csv('/tmp/pg_ducklake_test_file_access/in.csv');
SELECT count(*) FROM ducklake.read_csv(ARRAY['/tmp/pg_ducklake_test_file_access/in.csv']);
SELECT count(*) FROM ducklake.read_csv('file:///tmp/pg_ducklake_test_file_access/in.csv');
SELECT count(*) FROM ducklake.read_csv('/tmp/pg_ducklake_test_file_access/*.csv');
SELECT count(*) FROM ducklake.read_parquet('/tmp/pg_ducklake_test_file_access/in.parquet');
-- Relative paths start in the data directory; ".." does not lead out of an allowed directory.
SELECT count(*) FROM ducklake.read_csv('postgresql.conf', header := false, sep := '|');
SELECT count(*) FROM ducklake.read_csv('pg_ducklake/../postgresql.conf', header := false, sep := '|');
CALL ducklake.freeze('/tmp/pg_ducklake_test_file_access/reader.ducklake');

RESET ROLE;

-- ============================================================
-- 2. Writer without file roles
-- ============================================================
SET ROLE fa_writer;

INSERT INTO fa_local SELECT i, 'new' || i FROM generate_series(101, 200) i;
BEGIN;
INSERT INTO fa_local SELECT i, 'gone' || i FROM generate_series(201, 300) i;
SELECT count(*), sum(a) FROM fa_local;
ROLLBACK;
SELECT count(*), sum(a) FROM fa_local;

SELECT count(*) FROM ducklake.read_csv('/tmp/pg_ducklake_test_file_access/in.csv');
CALL ducklake.freeze('/tmp/pg_ducklake_test_file_access/writer.ducklake');

RESET ROLE;

-- ============================================================
-- 3. ducklake_superuser member without file roles
-- ============================================================
SET ROLE fa_admin;

SELECT count(*), sum(a) FROM fa_local;
UPDATE fa_local SET b = 'changed' WHERE a = 1;
DELETE FROM fa_local WHERE a = 2;
SELECT count(*), sum(a) FROM fa_local;

-- Reading
SELECT count(*) FROM ducklake.read_csv('/tmp/pg_ducklake_test_file_access/in.csv');
SELECT count(*) FROM ducklake.query($$ SELECT * FROM read_text('/tmp/pg_ducklake_test_file_access/in.csv') $$);
SELECT count(*) FROM ducklake.query($$ SELECT * FROM read_blob('/tmp/pg_ducklake_test_file_access/in.csv') $$);
SELECT count(*) FROM ducklake.query($$ SELECT * FROM glob('/tmp/pg_ducklake_test_file_access/*') $$);
SELECT ducklake.raw_query($$ CREATE TEMP TABLE fa_in (a int, b text); COPY fa_in FROM '/tmp/pg_ducklake_test_file_access/in.csv' $$);
SELECT ducklake.raw_query($$ CALL ducklake_add_data_files('pgducklake', 'fa_local', '/tmp/pg_ducklake_test_file_access/*.parquet', schema => 'public') $$);

-- Writing
SELECT ducklake.raw_query($$ COPY (SELECT 1) TO '/tmp/pg_ducklake_test_file_access/admin.csv' $$);
SELECT ducklake.raw_query($$ EXPORT DATABASE '/tmp/pg_ducklake_test_file_access/admin_export' $$);
SELECT ducklake.raw_query($$ SET log_query_path = '/tmp/pg_ducklake_test_file_access/admin_queries.log' $$);
CALL ducklake.freeze('/tmp/pg_ducklake_test_file_access/admin.ducklake');

-- Database files and extensions
SELECT ducklake.raw_query($$ ATTACH '/tmp/pg_ducklake_test_file_access/admin.db' AS fa_admin_db $$);
SELECT ducklake.raw_query($$ ATTACH 'ducklake:/tmp/pg_ducklake_test_file_access/admin_lake.db' AS fa_admin_lake $$);
SELECT ducklake.raw_query($$ ATTACH '/tmp/pg_ducklake_test_file_access/admin.sqlite' AS fa_admin_sqlite (TYPE sqlite) $$);
SELECT ducklake.raw_query($$ INSTALL json $$);
SELECT ducklake.raw_query($$ LOAD '/tmp/pg_ducklake_test_file_access/x.duckdb_extension' $$);
SELECT ducklake.raw_query($$ ATTACH ':memory:' AS fa_admin_memory $$);
SELECT ducklake.raw_query($$ DETACH fa_admin_memory $$);

-- The log is shared and cannot go to a file.
SELECT ducklake.raw_query($$ CALL enable_logging(storage = 'file', storage_path = '/tmp/pg_ducklake_test_file_access/logs') $$);
SELECT count(*) FROM ducklake.query($$ SELECT * FROM enable_logging(storage_config = {'path': '/tmp/pg_ducklake_test_file_access/logs'}) $$);

-- Where table data lives
CREATE TABLE fa_outside (a int) USING ducklake WITH (ducklake.table_path = '/tmp/pg_ducklake_test_file_access/tables');
SET ducklake.default_table_path = '/tmp/pg_ducklake_test_file_access/tables';
CREATE TABLE fa_outside (a int) USING ducklake;
SELECT ducklake.raw_query($$ CREATE TABLE pgducklake.public.fa_outside (a int) $$);
-- Statements that create no table are not affected by the setting.
SELECT count(*) FROM fa_local;
RESET ducklake.default_table_path;
CREATE SERVER fa_frozen FOREIGN DATA WRAPPER ducklake_fdw
    OPTIONS (frozen_url '/tmp/pg_ducklake_test_file_access/admin.ducklake');

-- Below the data directory every role may choose paths.
CREATE TABLE fa_inside (a int) USING ducklake WITH (ducklake.table_path = :'inside_path');
CALL ducklake.set_option('data_inlining_row_limit', 0, 'fa_inside'::regclass);
INSERT INTO fa_inside SELECT i FROM generate_series(1, 50) i;
SELECT count(*), sum(a) FROM fa_inside;
DROP TABLE fa_inside;
CALL ducklake.freeze(:'inside_file');
-- Not below the directory of another database, nor next to the directories of the databases.
CREATE TABLE fa_other (a int) USING ducklake WITH (ducklake.table_path = :'other_database_path');
CREATE TABLE fa_shared (a int) USING ducklake WITH (ducklake.table_path = :'shared_root_path');
-- A remote path needs no file role.
CREATE SERVER fa_remote FOREIGN DATA WRAPPER ducklake_fdw
    OPTIONS (frozen_url 'https://example.invalid/lake.ducklake');
DROP SERVER fa_remote;

RESET ROLE;

\! ls /tmp/pg_ducklake_test_file_access

-- ============================================================
-- 4. With pg_read_server_files and pg_write_server_files
-- ============================================================
SET ROLE fa_files;

SELECT count(*) FROM ducklake.read_csv('/tmp/pg_ducklake_test_file_access/in.csv');
SELECT count(*) FROM ducklake.read_csv('file:///tmp/pg_ducklake_test_file_access/in.csv');
SELECT count(*) FROM ducklake.query($$ SELECT * FROM read_text('/tmp/pg_ducklake_test_file_access/in.csv') $$);
SELECT count(*) FROM ducklake.query($$ SELECT * FROM glob('/tmp/pg_ducklake_test_file_access/*.csv') $$);
SELECT ducklake.raw_query($$ CREATE TEMP TABLE fa_in2 (a int, b text); COPY fa_in2 FROM '/tmp/pg_ducklake_test_file_access/in.csv' $$);
SELECT ducklake.raw_query($$ COPY (SELECT 1 AS a) TO '/tmp/pg_ducklake_test_file_access/files.csv' $$);
SELECT count(*) FROM ducklake.read_csv('/tmp/pg_ducklake_test_file_access/files.csv');
SELECT ducklake.raw_query($$ ATTACH '/tmp/pg_ducklake_test_file_access/files.db' AS fa_files_db $$);
SELECT ducklake.raw_query($$ CREATE TABLE fa_files_db.t AS SELECT 42 AS a $$);
SELECT * FROM ducklake.query($$ SELECT a FROM fa_files_db.t $$);
SELECT ducklake.raw_query($$ DETACH fa_files_db $$);

CREATE TABLE fa_outside (a int) USING ducklake WITH (ducklake.table_path = '/tmp/pg_ducklake_test_file_access/tables');
CALL ducklake.set_option('data_inlining_row_limit', 0, 'fa_outside'::regclass);
INSERT INTO fa_outside SELECT i FROM generate_series(1, 50) i;
BEGIN;
INSERT INTO fa_outside SELECT i FROM generate_series(51, 100) i;
ROLLBACK;
SELECT count(*), sum(a) FROM fa_outside;
GRANT SELECT ON fa_outside TO ducklake_reader;
GRANT SELECT, INSERT ON fa_outside TO ducklake_writer;

CALL ducklake.freeze('/tmp/pg_ducklake_test_file_access/files.ducklake');
CREATE SERVER fa_frozen FOREIGN DATA WRAPPER ducklake_fdw
    OPTIONS (frozen_url '/tmp/pg_ducklake_test_file_access/files.ducklake');
CREATE FOREIGN TABLE fa_frozen_local (a int, b text) SERVER fa_frozen
    OPTIONS (schema_name 'public', table_name 'fa_local');
GRANT SELECT ON fa_frozen_local TO ducklake_reader;

RESET ROLE;

-- ============================================================
-- 5. Data a file role placed outside the data directory
-- ============================================================
SET ROLE fa_reader;

-- The frozen catalog was chosen by the server's owner; its data files are in the data directory.
SELECT count(*), sum(a) FROM fa_frozen_local;
-- Table data outside the allowed directories needs the file role.
SELECT sum(a) FROM fa_outside;

RESET ROLE;

SELECT sum(a) FROM fa_outside;

-- ============================================================
-- 6. ducklake.allowed_directories opens a directory to every role
-- ============================================================
ALTER SYSTEM SET ducklake.allowed_directories = 'relative/path';
ALTER SYSTEM SET ducklake.allowed_directories = '/tmp/pg_ducklake_test_file_access/tables, /tmp/pg_ducklake_test_file_access/more';
SELECT pg_reload_conf();

SET ROLE fa_reader;
-- The worker applies the reload before its next statement; wait for that.
DO $$
BEGIN
    FOR i IN 1..100 LOOP
        BEGIN
            PERFORM sum(a) FROM fa_outside;
            RETURN;
        EXCEPTION WHEN insufficient_privilege THEN
            PERFORM pg_sleep(0.1);
        END;
    END LOOP;
    RAISE EXCEPTION 'the worker did not apply ducklake.allowed_directories';
END
$$;
SELECT sum(a) FROM fa_outside;
SELECT count(*) FROM ducklake.read_csv('/tmp/pg_ducklake_test_file_access/in.csv');
RESET ROLE;

SET ROLE fa_writer;
INSERT INTO fa_outside SELECT i FROM generate_series(51, 100) i;
SELECT count(*), sum(a) FROM fa_outside;
RESET ROLE;

SET ROLE fa_admin;
CREATE TABLE fa_more (a int) USING ducklake WITH (ducklake.table_path = '/tmp/pg_ducklake_test_file_access/more');
CALL ducklake.set_option('data_inlining_row_limit', 0, 'fa_more'::regclass);
INSERT INTO fa_more SELECT i FROM generate_series(1, 10) i;
SELECT count(*), sum(a) FROM fa_more;
DROP TABLE fa_more;
SELECT ducklake.raw_query($$ COPY (SELECT 1) TO '/tmp/pg_ducklake_test_file_access/more/../escaped.csv' $$);
RESET ROLE;

ALTER SYSTEM RESET ducklake.allowed_directories;
SELECT pg_reload_conf();

-- ============================================================
-- Cleanup
-- ============================================================
SET client_min_messages = warning;
SELECT ducklake.raw_query('DETACH DATABASE IF EXISTS fa_frozen');
RESET client_min_messages;
DROP FOREIGN TABLE fa_frozen_local;
DROP SERVER fa_frozen;
DROP TABLE fa_outside;
DROP TABLE fa_local;
REASSIGN OWNED BY fa_admin, fa_files TO CURRENT_USER;
REVOKE CREATE ON SCHEMA public FROM fa_admin, fa_files;
REVOKE USAGE ON FOREIGN DATA WRAPPER ducklake_fdw FROM fa_admin, fa_files;
DROP USER fa_reader, fa_writer, fa_admin, fa_files;
\! rm -rf /tmp/pg_ducklake_test_file_access
