-- Upstream: test/sql/catalog/schema_path_changes.test
-- Snapshot history decodes schema paths without confusing literal dots or quotes.

CREATE SCHEMA "upstream_a.b";
CREATE TABLE "upstream_a.b"."t.q" (i integer) USING ducklake;
SELECT max(r['snapshot_id']::bigint) AS vtable FROM ducklake.snapshots() AS r \gset

SELECT changes_made FROM ducklake.ducklake_snapshot_changes
WHERE snapshot_id IN (:vtable - 1, :vtable) ORDER BY snapshot_id;
SELECT * FROM ducklake.query($$
  SELECT map_extract(changes, 'tables_created')[1][1] AS created
  FROM pgducklake.snapshots() ORDER BY snapshot_id DESC LIMIT 1
$$);

-- Read a nested writer's history without requiring nested DDL in this reader.
BEGIN;
UPDATE ducklake.ducklake_snapshot_changes
SET changes_made = 'created_schema:"a"."b",created_schema:"a.b",created_schema:"a"."b""c",created_schema:"select",created_schema:"two words",created_schema:"42",created_schema:"a"."select",created_table:"a"."b"."t",created_view:"a"."b"."v",created_scalar_macro:"a"."b"."m",created_table_macro:"a"."b"."tm"'
WHERE snapshot_id = :vtable;
SELECT * FROM ducklake.query($$
  SELECT unnest(map_extract(changes, 'schemas_created')[1]) AS s
  FROM pgducklake.snapshots() WHERE snapshot_id = (SELECT max(snapshot_id) FROM pgducklake.snapshots()) ORDER BY s
$$);
SELECT * FROM ducklake.query($$
  SELECT map_extract(changes, 'tables_created')[1][1] AS t, map_extract(changes, 'views_created')[1][1] AS v,
         map_extract(changes, 'scalar_macros_created')[1][1] AS m, map_extract(changes, 'table_macros_created')[1][1] AS tm
  FROM pgducklake.snapshots() ORDER BY snapshot_id DESC LIMIT 1
$$);
ROLLBACK;

DROP SCHEMA "upstream_a.b" CASCADE;
