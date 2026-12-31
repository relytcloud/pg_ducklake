-- Upstream: test/sql/catalog/stable_entry_oids.test
-- Skip: DuckLake views and macros have no PostgreSQL DDL; schema and table oids are ported.
-- Schemas and tables keep their DuckDB catalog oid across catalog changes.

CREATE SCHEMA upstream_stable_oids;
CREATE TABLE upstream_stable_oids.t (i integer) USING ducklake;
SELECT ducklake.raw_query($$
  SET VARIABLE upstream_schema_oid = (SELECT oid FROM duckdb_schemas()
    WHERE database_name = 'pgducklake' AND schema_name = 'upstream_stable_oids')
$$);
SELECT ducklake.raw_query($$
  SET VARIABLE upstream_table_oid = (SELECT table_oid FROM duckdb_tables()
    WHERE database_name = 'pgducklake' AND schema_name = 'upstream_stable_oids')
$$);
SELECT * FROM ducklake.query($$
  SELECT getvariable('upstream_schema_oid') IS NOT NULL AS has_schema_oid,
         getvariable('upstream_table_oid') IS NOT NULL AS has_table_oid
$$);

CREATE SCHEMA upstream_stable_oids_other;
CREATE TABLE upstream_stable_oids_other.t (i integer) USING ducklake;
ALTER TABLE upstream_stable_oids.t ADD COLUMN j integer;
ALTER TABLE upstream_stable_oids.t RENAME TO t2;
SELECT * FROM ducklake.query($$
  SELECT (SELECT oid FROM duckdb_schemas() WHERE database_name = 'pgducklake' AND schema_name = 'upstream_stable_oids')
           = getvariable('upstream_schema_oid') AS same_schema_oid,
         (SELECT table_oid FROM duckdb_tables() WHERE database_name = 'pgducklake' AND schema_name = 'upstream_stable_oids'
           AND table_name = 't2') = getvariable('upstream_table_oid') AS same_table_oid
$$);

-- also within the transaction that alters the table
BEGIN;
ALTER TABLE upstream_stable_oids.t2 ADD COLUMN k integer;
SELECT * FROM ducklake.query($$
  SELECT (SELECT table_oid FROM duckdb_tables() WHERE database_name = 'pgducklake' AND schema_name = 'upstream_stable_oids'
           AND table_name = 't2') = getvariable('upstream_table_oid') AS same_table_oid
$$);
COMMIT;

-- entries created in a transaction keep their oid when it commits
BEGIN;
CREATE SCHEMA upstream_stable_oids_s2;
CREATE TABLE upstream_stable_oids_s2.t (i integer) USING ducklake;
SELECT ducklake.raw_query($$
  SET VARIABLE upstream_created_oids = [
    (SELECT oid FROM duckdb_schemas() WHERE database_name = 'pgducklake' AND schema_name = 'upstream_stable_oids_s2'),
    (SELECT table_oid FROM duckdb_tables() WHERE database_name = 'pgducklake' AND schema_name = 'upstream_stable_oids_s2')]
$$);
COMMIT;
SELECT * FROM ducklake.query($$
  SELECT [(SELECT oid FROM duckdb_schemas() WHERE database_name = 'pgducklake' AND schema_name = 'upstream_stable_oids_s2'),
          (SELECT table_oid FROM duckdb_tables() WHERE database_name = 'pgducklake' AND schema_name = 'upstream_stable_oids_s2')]
           = getvariable('upstream_created_oids') AS same_oids,
         len(list_filter(getvariable('upstream_created_oids'), lambda x: x IS NOT NULL)) AS created
$$);

SELECT ducklake.raw_query($$ RESET VARIABLE upstream_schema_oid $$);
SELECT ducklake.raw_query($$ RESET VARIABLE upstream_table_oid $$);
SELECT ducklake.raw_query($$ RESET VARIABLE upstream_created_oids $$);
DROP SCHEMA upstream_stable_oids CASCADE;
DROP SCHEMA upstream_stable_oids_other CASCADE;
DROP SCHEMA upstream_stable_oids_s2 CASCADE;
