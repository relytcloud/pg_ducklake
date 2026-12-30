-- Upstream: test/sql/catalog/schema_transaction_identity.test
-- Skip: DuckLake views and macros have no PostgreSQL DDL; only the table identity is ported.
-- Recreated schemas keep transaction-local tables separate from historical schemas.

CREATE SCHEMA upstream_schema_identity;
CREATE TABLE upstream_schema_identity.t USING ducklake AS SELECT 1 AS i;
SELECT max(r['snapshot_id']::bigint) AS vold FROM ducklake.snapshots() AS r \gset
DROP SCHEMA upstream_schema_identity CASCADE;
CREATE SCHEMA upstream_schema_identity;

BEGIN;
CREATE TABLE upstream_schema_identity.t USING ducklake AS SELECT 99 AS i;
SELECT * FROM upstream_schema_identity.t;
SELECT r['i']::integer AS i FROM ducklake.time_travel('upstream_schema_identity', 't', :vold) AS r;
DROP SCHEMA upstream_schema_identity CASCADE;
CREATE SCHEMA upstream_schema_identity;
CREATE TABLE upstream_schema_identity.t USING ducklake AS SELECT 100 AS i;
SELECT * FROM upstream_schema_identity.t;
ROLLBACK;

SELECT count(*) FROM ducklake.ducklake_table t JOIN ducklake.ducklake_schema s USING (schema_id)
WHERE s.schema_name = 'upstream_schema_identity' AND t.end_snapshot IS NULL;
SELECT r['i']::integer AS i FROM ducklake.time_travel('upstream_schema_identity', 't', :vold) AS r;

DROP SCHEMA upstream_schema_identity CASCADE;
