-- ducklake.add_data_files() registers existing Parquet files as table data.
\! rm -rf /tmp/pg_ducklake_test_add_data_files
\! mkdir -p /tmp/pg_ducklake_test_add_data_files/hive/region=eu

SELECT ducklake.raw_query($$ COPY (SELECT i::INTEGER AS id, 'a' || i AS name FROM range(3) t(i)) TO '/tmp/pg_ducklake_test_add_data_files/f1.parquet' $$);
SELECT ducklake.raw_query($$ COPY (SELECT i::INTEGER AS id, 'b' || i AS name FROM range(3, 5) t(i)) TO '/tmp/pg_ducklake_test_add_data_files/f2.parquet' $$);
SELECT ducklake.raw_query($$ COPY (SELECT 10::INTEGER AS id) TO '/tmp/pg_ducklake_test_add_data_files/missing.parquet' $$);
SELECT ducklake.raw_query($$ COPY (SELECT 20::INTEGER AS id, 'x' AS name, 1 AS more) TO '/tmp/pg_ducklake_test_add_data_files/extra.parquet' $$);
SELECT ducklake.raw_query($$ COPY (SELECT 30::INTEGER AS id) TO '/tmp/pg_ducklake_test_add_data_files/hive/region=eu/f.parquet' $$);
SELECT ducklake.raw_query($$ COPY (SELECT 40::INTEGER AS id, 'quote' AS name) TO '/tmp/pg_ducklake_test_add_data_files/it''s.parquet' $$);

CREATE SCHEMA "Add Files";
CREATE TABLE "Add Files"."it's" (id int, name text) USING ducklake;

-- A file belongs to one table, so each step below adds its own copies.
\! cd /tmp/pg_ducklake_test_add_data_files && mkdir copy pgducklake && for i in 1 2; do cp f$i.parquet copy/g$i.parquet; cp f$i.parquet copy/h$i.parquet; done
\! cd /tmp/pg_ducklake_test_add_data_files && for i in 1 2; do cp f1.parquet copy/s$i.parquet; done; cp f1.parquet pgducklake/p.parquet; cp f1.parquet copy/quote.parquet

-- One path, a list of paths, a glob
SELECT ducklake.add_data_files('"Add Files"."it''s"', '/tmp/pg_ducklake_test_add_data_files/f1.parquet');
SELECT ducklake.add_data_files('"Add Files"."it''s"', ARRAY['/tmp/pg_ducklake_test_add_data_files/f2.parquet', '/tmp/pg_ducklake_test_add_data_files/it''s.parquet']);
SELECT * FROM "Add Files"."it's" ORDER BY id;
CREATE TABLE adf (id int, name text) USING ducklake;
SELECT ducklake.add_data_files('adf', '/tmp/pg_ducklake_test_add_data_files/copy/g*.parquet');
SELECT count(*), sum(id) FROM adf;

-- The files are registered in place.
SELECT count(*) FROM ducklake.list_files('adf'::regclass) f WHERE f['data_file']::text LIKE '/tmp/pg_ducklake_test_add_data_files/copy/g_.parquet';

-- Paths from a table and a prepared statement
TRUNCATE adf;
CREATE TEMP TABLE adf_paths AS SELECT format('/tmp/pg_ducklake_test_add_data_files/copy/h%s.parquet', i) AS path FROM generate_series(1, 2) i;
SELECT ducklake.add_data_files('adf', path) FROM adf_paths;
SELECT count(*), sum(id) FROM adf;
PREPARE adf_add(regclass, text) AS SELECT ducklake.add_data_files($1, $2);
EXECUTE adf_add('adf', '/tmp/pg_ducklake_test_add_data_files/copy/quote.parquet');
SELECT count(*), sum(id) FROM adf;

-- Transactional
TRUNCATE adf;
BEGIN;
SELECT ducklake.add_data_files('adf', '/tmp/pg_ducklake_test_add_data_files/copy/s2.parquet');
INSERT INTO adf VALUES (100, 'row');
SELECT count(*) FROM adf;
ROLLBACK;
SELECT count(*) FROM adf;
BEGIN;
CREATE TABLE adf_new (id int, name text) USING ducklake;
SELECT ducklake.add_data_files('adf_new', '/tmp/pg_ducklake_test_add_data_files/copy/s1.parquet');
COMMIT;
SELECT count(*) FROM adf_new;
BEGIN READ ONLY;
SELECT ducklake.add_data_files('adf', '/tmp/pg_ducklake_test_add_data_files/copy/s2.parquet');
ROLLBACK;

-- Options
SELECT ducklake.add_data_files('adf', '/tmp/pg_ducklake_test_add_data_files/missing.parquet');
SELECT ducklake.add_data_files('adf', '/tmp/pg_ducklake_test_add_data_files/missing.parquet', allow_missing => true);
SELECT ducklake.add_data_files('adf', '/tmp/pg_ducklake_test_add_data_files/extra.parquet');
SELECT ducklake.add_data_files('adf', ARRAY['/tmp/pg_ducklake_test_add_data_files/extra.parquet'], ignore_extra_columns => true);
SELECT * FROM adf ORDER BY id;
CREATE TABLE adf_hive (id int, region text) USING ducklake;
SELECT ducklake.add_data_files('adf_hive', '/tmp/pg_ducklake_test_add_data_files/hive/*/*.parquet', hive_partitioning => false);
SELECT ducklake.add_data_files('adf_hive', '/tmp/pg_ducklake_test_add_data_files/hive/*/*.parquet');
SELECT * FROM adf_hive;

-- Errors
CREATE TEMP TABLE adf_heap (id int, name text);
SELECT ducklake.add_data_files('adf_heap', '/tmp/pg_ducklake_test_add_data_files/f1.parquet');
SELECT ducklake.add_data_files(NULL, '/tmp/pg_ducklake_test_add_data_files/f1.parquet');
SELECT ducklake.add_data_files('adf', NULL::text);
SELECT ducklake.add_data_files('adf', ARRAY['/tmp/pg_ducklake_test_add_data_files/f1.parquet', NULL]);
SELECT ducklake.add_data_files('adf', '/tmp/pg_ducklake_test_add_data_files/none.parquet');

-- The name of the catalog inside a path
SELECT ducklake.add_data_files('adf', '/tmp/pg_ducklake_test_add_data_files/pgducklake/p.parquet');

-- A file the catalog knows, in another spelling, another table or an older snapshot
SELECT ducklake.add_data_files('adf', '/tmp/pg_ducklake_test_add_data_files/copy/../pgducklake/p.parquet');
SELECT ducklake.add_data_files('adf_new', '/tmp/pg_ducklake_test_add_data_files/pgducklake/*.parquet');
SELECT ducklake.add_data_files('adf', '/tmp/pg_ducklake_test_add_data_files/copy/g1.parquet');
-- A directory is not expanded: DuckLake would add the known files below it again.
SELECT ducklake.add_data_files('adf', '/tmp/pg_ducklake_test_add_data_files/copy');
SELECT ducklake.add_data_files('adf', ARRAY['/tmp/pg_ducklake_test_add_data_files/copy/s2.parquet', '/tmp/pg_ducklake_test_add_data_files/copy/']);
SELECT ducklake.add_data_files('adf', '');
CREATE TABLE adf_native (id int, name text) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'adf_native'::regclass);
INSERT INTO adf_native VALUES (1, 'a');
SELECT f['data_file']::text AS native_file FROM ducklake.list_files('adf_native'::regclass) f \gset
\set VERBOSITY sqlstate
SELECT ducklake.add_data_files('adf', :'native_file');
-- A delete file is known too: as data of another table it would be cleaned up with that table.
INSERT INTO adf_native VALUES (2, 'b'), (3, 'c');
DELETE FROM adf_native WHERE id = 2;
CREATE TABLE adf_deletes (file_path text, pos bigint) USING ducklake;
SELECT regexp_replace(:'native_file', '[^/]*$', '') || path AS native_delete_file FROM ducklake.ducklake_delete_file ORDER BY delete_file_id DESC LIMIT 1 \gset
SELECT ducklake.add_data_files('adf_deletes', :'native_delete_file');
\set VERBOSITY default
SELECT * FROM ducklake.merge_adjacent_files('"Add Files"."it''s"'::regclass);
SELECT ducklake.add_data_files('adf', '/tmp/pg_ducklake_test_add_data_files/f1.parquet');

-- Privileges: INSERT on the table, and the file roles outside the data directories
GRANT ALL ON ALL TABLES IN SCHEMA ducklake TO ducklake_writer;
GRANT ALL ON ALL SEQUENCES IN SCHEMA ducklake TO ducklake_writer;
CREATE USER adf_writer IN ROLE ducklake_writer;
SET ROLE adf_writer;
SELECT ducklake.add_data_files('adf', '/tmp/pg_ducklake_test_add_data_files/copy/s2.parquet');
RESET ROLE;
GRANT INSERT ON adf TO adf_writer;
SET ROLE adf_writer;
SELECT ducklake.add_data_files('adf', '/tmp/pg_ducklake_test_add_data_files/copy/s2.parquet');
RESET ROLE;
GRANT pg_write_server_files TO adf_writer;
SET ROLE adf_writer;
SELECT ducklake.add_data_files('adf', '/tmp/pg_ducklake_test_add_data_files/copy/s2.parquet');
RESET ROLE;
GRANT pg_read_server_files TO adf_writer;
SET ROLE adf_writer;
SELECT ducklake.add_data_files('adf', '/tmp/pg_ducklake_test_add_data_files/copy/s2.parquet');
RESET ROLE;
SELECT count(*) FROM adf;

-- A trigger would not fire.
CREATE FUNCTION adf_trigger() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END';
CREATE TRIGGER adf_trigger BEFORE INSERT ON adf FOR EACH ROW EXECUTE FUNCTION adf_trigger();
SELECT ducklake.add_data_files('adf', '/tmp/pg_ducklake_test_add_data_files/copy/s2.parquet');

DROP TABLE adf, adf_new, adf_native, adf_deletes, adf_hive, "Add Files"."it's";
DROP SCHEMA "Add Files";
DELETE FROM ducklake.ducklake_metadata WHERE key = 'data_inlining_row_limit' AND scope = 'table';
DROP FUNCTION adf_trigger();
DROP USER adf_writer;
\! rm -rf /tmp/pg_ducklake_test_add_data_files
