-- Upstream: test/sql/metadata/load_inconsistent_catalog.test
-- The catalog is reloaded with recycle_ddb() and repaired after each case.
-- Omitted: STRUCT columns (no PostgreSQL spelling) and DuckLake views (PostgreSQL views are not stored in ducklake_view).
CREATE TABLE upstream_load_inconsistent (i integer) USING ducklake;
INSERT INTO upstream_load_inconsistent VALUES (1);
SELECT table_id AS tid, schema_id AS sid FROM ducklake.ducklake_table WHERE table_name = 'upstream_load_inconsistent' AND end_snapshot IS NULL \gset
-- a table that references a schema that does not exist
UPDATE ducklake.ducklake_table SET schema_id = 999999 WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
\set VERBOSITY sqlstate
SELECT * FROM upstream_load_inconsistent;
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%table with id ' || :tid || ' references schema id 999999 that does not exist%' AS missing_schema_error;
UPDATE ducklake.ducklake_table SET schema_id = :sid WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_load_inconsistent;
-- a table without any columns
UPDATE ducklake.ducklake_column SET table_id = -table_id WHERE table_id = :tid;
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_load_inconsistent;
UPDATE ducklake.ducklake_column SET table_id = -table_id WHERE table_id = -(:tid);
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_load_inconsistent;
DROP TABLE upstream_load_inconsistent;
