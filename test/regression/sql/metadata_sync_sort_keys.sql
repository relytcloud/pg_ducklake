-- Sort keys set by an external DuckDB client are mirrored as ducklake_sorted indexes.
-- The client is simulated by writing its commit into the metadata tables, snapshot row first, as in metadata_sync.

CREATE TABLE sync_sorted ("MixedCase" int, "needs quoting" text, "order" int, plain int) USING ducklake;

CREATE FUNCTION sync_sorted_index() RETURNS text LANGUAGE sql AS $$
  SELECT pg_get_indexdef(i.indexrelid)
  FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_am a ON a.oid = c.relam
  WHERE i.indrelid = 'sync_sorted'::regclass AND a.amname = 'ducklake_sorted'
$$;

SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'sync_sorted' AND end_snapshot IS NULL \gset

SELECT snapshot_id AS cur_snap, next_catalog_id AS cur_cat_id,
       next_file_id AS cur_file_id, schema_version AS cur_sv
FROM ducklake.ducklake_snapshot
ORDER BY snapshot_id DESC LIMIT 1 \gset

-- DuckDB stores the keys as written: unquoted in any case, quoted where it has to.
BEGIN;
INSERT INTO ducklake.ducklake_snapshot
VALUES (:cur_snap + 1, now(), :cur_sv + 1, :cur_cat_id + 1, :cur_file_id);
INSERT INTO ducklake.ducklake_sort_info VALUES (:cur_cat_id, :tid, :cur_snap + 1, NULL);
INSERT INTO ducklake.ducklake_sort_expression VALUES
  (:cur_cat_id, :tid, 0, 'mixedcase', 'duckdb', 'DESC', 'NULLS_LAST'),
  (:cur_cat_id, :tid, 1, '"needs quoting"', 'duckdb', 'ASC', 'NULLS_FIRST'),
  (:cur_cat_id, :tid, 2, '"order"', 'duckdb', 'ASC', 'NULLS_LAST'),
  (:cur_cat_id, :tid, 3, 'PLAIN', 'duckdb', 'ASC', 'NULLS_LAST');
INSERT INTO ducklake.ducklake_snapshot_changes (snapshot_id, changes_made)
VALUES (:cur_snap + 1, 'altered_table:' || :tid);
COMMIT;

SELECT sync_sorted_index();

-- A key PostgreSQL cannot hold as an index does not fail the commit; the stale index goes away.
BEGIN;
INSERT INTO ducklake.ducklake_snapshot
VALUES (:cur_snap + 2, now(), :cur_sv + 2, :cur_cat_id + 2, :cur_file_id);
UPDATE ducklake.ducklake_sort_info SET end_snapshot = :cur_snap + 2 WHERE sort_id = :cur_cat_id;
INSERT INTO ducklake.ducklake_sort_info VALUES (:cur_cat_id + 1, :tid, :cur_snap + 2, NULL);
INSERT INTO ducklake.ducklake_sort_expression VALUES
  (:cur_cat_id + 1, :tid, 0, 'plain', 'duckdb', 'ASC', 'NULLS_LAST'),
  (:cur_cat_id + 1, :tid, 1, 'TRY_CAST("needs quoting" AS INTEGER)', 'duckdb', 'DESC', 'NULLS_LAST');
INSERT INTO ducklake.ducklake_snapshot_changes (snapshot_id, changes_made)
VALUES (:cur_snap + 2, 'altered_table:' || :tid);
COMMIT;

SELECT sync_sorted_index();

-- The next plain key is mirrored again.
BEGIN;
INSERT INTO ducklake.ducklake_snapshot
VALUES (:cur_snap + 3, now(), :cur_sv + 3, :cur_cat_id + 3, :cur_file_id);
UPDATE ducklake.ducklake_sort_info SET end_snapshot = :cur_snap + 3 WHERE sort_id = :cur_cat_id + 1;
INSERT INTO ducklake.ducklake_sort_info VALUES (:cur_cat_id + 2, :tid, :cur_snap + 3, NULL);
INSERT INTO ducklake.ducklake_sort_expression VALUES
  (:cur_cat_id + 2, :tid, 0, 'plain', 'duckdb', 'DESC', 'NULLS_FIRST');
INSERT INTO ducklake.ducklake_snapshot_changes (snapshot_id, changes_made)
VALUES (:cur_snap + 3, 'altered_table:' || :tid);
COMMIT;

SELECT sync_sorted_index();

DROP FUNCTION sync_sorted_index();
DROP TABLE sync_sorted;
