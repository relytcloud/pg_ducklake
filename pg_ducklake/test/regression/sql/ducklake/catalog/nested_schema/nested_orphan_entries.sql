-- Upstream: test/sql/catalog/nested_schema/nested_orphan_entries.test
-- Partitions, sorts and child schemas of an orphaned schema are skipped when loading.
-- PostgreSQL cannot create nested schemas, so parent_schema_id is hand-written.
CREATE SCHEMA upstream_noe_b;
CREATE SCHEMA upstream_noe_c;
CREATE TABLE upstream_noe_b.t (i integer, j integer) USING ducklake;
CALL ducklake.set_partition('upstream_noe_b.t'::regclass, 'i');
CALL ducklake.set_sort('upstream_noe_b.t'::regclass, 'j');
CREATE TABLE upstream_noe_c.t2 (k integer) USING ducklake;
CREATE TABLE upstream_noe_keep USING ducklake AS SELECT 42 AS k;
SELECT schema_id AS b_id FROM ducklake.ducklake_schema
WHERE schema_name = 'upstream_noe_b' AND end_snapshot IS NULL \gset
SELECT table_id AS t_id FROM ducklake.ducklake_table
WHERE table_name = 't' AND schema_id = :b_id AND end_snapshot IS NULL \gset
UPDATE ducklake.ducklake_schema SET parent_schema_id = :b_id
WHERE schema_name = 'upstream_noe_c' AND end_snapshot IS NULL;

-- a writer that does not know about parent_schema_id can leave a child behind
UPDATE ducklake.ducklake_schema SET parent_schema_id = 4242 WHERE schema_id = :b_id;
CALL ducklake.recycle_ddb();
SELECT k FROM upstream_noe_keep;
SELECT * FROM ducklake.query($$
    SELECT count(*) AS n FROM duckdb_schemas()
    WHERE database_name = 'pgducklake' AND schema_name IN ('upstream_noe_b', 'upstream_noe_c')
$$);
\set VERBOSITY sqlstate
SELECT * FROM upstream_noe_b.t;
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%does not exist%' AS expected_error;

-- a partition of a table that is not in the catalog at all is reported
UPDATE ducklake.ducklake_schema SET parent_schema_id = NULL WHERE schema_id = :b_id;
UPDATE ducklake.ducklake_partition_info SET table_id = 4242 WHERE table_id = :t_id;
CALL ducklake.recycle_ddb();
\set VERBOSITY sqlstate
SELECT k FROM upstream_noe_keep;
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Could not find matching table for partition entry%' AS expected_error;

UPDATE ducklake.ducklake_partition_info SET table_id = :t_id WHERE table_id = 4242;
UPDATE ducklake.ducklake_schema SET parent_schema_id = NULL
WHERE schema_name = 'upstream_noe_c' AND end_snapshot IS NULL;
CALL ducklake.recycle_ddb();
SELECT k FROM upstream_noe_keep;
SELECT * FROM ducklake.get_partition('upstream_noe_b.t'::regclass);
DROP TABLE upstream_noe_keep;
DROP SCHEMA upstream_noe_b CASCADE;
DROP SCHEMA upstream_noe_c CASCADE;
