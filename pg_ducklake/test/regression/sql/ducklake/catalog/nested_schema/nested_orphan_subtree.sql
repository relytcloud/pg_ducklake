-- Upstream: test/sql/catalog/nested_schema/nested_orphan_subtree.test
-- Orphaned or cyclic schema rows do not make the entire lake unloadable.
-- PostgreSQL cannot create nested schemas, so parent_schema_id is hand-written.
CREATE SCHEMA upstream_nos_a;
CREATE SCHEMA upstream_nos_b;
CREATE TABLE upstream_nos_a.t USING ducklake AS SELECT 0 AS i;
CREATE TABLE upstream_nos_b.t USING ducklake AS SELECT 1 AS i;
CREATE TABLE upstream_nos_keep USING ducklake AS SELECT 42 AS k;

-- a writer that does not know about parent_schema_id can leave a child behind
UPDATE ducklake.ducklake_schema SET parent_schema_id = 4242
WHERE schema_name = 'upstream_nos_b' AND end_snapshot IS NULL;
CALL ducklake.recycle_ddb();
SELECT k FROM upstream_nos_keep;
SELECT * FROM ducklake.query($$
    SELECT count(*) AS n FROM duckdb_schemas() WHERE database_name = 'pgducklake' AND schema_name = 'upstream_nos_b'
$$);
\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$ SELECT * FROM pgducklake.upstream_nos_a.upstream_nos_b.t $$);
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%does not exist%' AS expected_error;

-- the subtree comes back once its parent is visible again
UPDATE ducklake.ducklake_schema SET parent_schema_id =
    (SELECT schema_id FROM ducklake.ducklake_schema WHERE schema_name = 'upstream_nos_a' AND end_snapshot IS NULL)
WHERE schema_name = 'upstream_nos_b' AND end_snapshot IS NULL;
CALL ducklake.recycle_ddb();
SELECT k FROM upstream_nos_keep;
SELECT * FROM ducklake.query($$ SELECT i FROM pgducklake.upstream_nos_a.upstream_nos_b.t $$);
SELECT * FROM ducklake.query($$
    SELECT schema_name, parent_schema FROM duckdb_schemas()
    WHERE database_name = 'pgducklake' AND schema_name LIKE 'upstream_nos_%' ORDER BY ALL
$$);

-- a cyclic parent chain is reported instead of silently dropping schemas
UPDATE ducklake.ducklake_schema SET parent_schema_id =
    (SELECT schema_id FROM ducklake.ducklake_schema WHERE schema_name = 'upstream_nos_b' AND end_snapshot IS NULL)
WHERE schema_name = 'upstream_nos_a' AND end_snapshot IS NULL;
CALL ducklake.recycle_ddb();
\set VERBOSITY sqlstate
SELECT k FROM upstream_nos_keep;
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%cyclic parent schema chain%' AS expected_error;

-- a schema that is its own parent is rejected as well
UPDATE ducklake.ducklake_schema SET parent_schema_id = NULL
WHERE schema_name = 'upstream_nos_a' AND end_snapshot IS NULL;
UPDATE ducklake.ducklake_schema SET parent_schema_id = schema_id
WHERE schema_name = 'upstream_nos_b' AND end_snapshot IS NULL;
CALL ducklake.recycle_ddb();
\set VERBOSITY sqlstate
SELECT k FROM upstream_nos_keep;
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%cyclic parent schema chain%' AS expected_error;

UPDATE ducklake.ducklake_schema SET parent_schema_id = NULL
WHERE schema_name = 'upstream_nos_b' AND end_snapshot IS NULL;
CALL ducklake.recycle_ddb();
SELECT k FROM upstream_nos_keep;
SELECT i FROM upstream_nos_b.t;
DROP TABLE upstream_nos_keep;
DROP SCHEMA upstream_nos_a CASCADE;
DROP SCHEMA upstream_nos_b CASCADE;
