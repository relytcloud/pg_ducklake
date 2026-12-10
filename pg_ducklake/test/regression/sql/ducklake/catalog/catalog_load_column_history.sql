-- Upstream: test/sql/catalog/catalog_load_column_history.test
-- Skip: the DuckLakeMetadata query log and EXPLAIN of the DuckDB-file catalog scan have no SPI equivalent.
-- A reloaded catalog shows the current columns and, with time travel, the historical ones.

CREATE TABLE upstream_column_history (a integer, b integer) USING ducklake;
ALTER TABLE upstream_column_history ADD COLUMN x integer;
SELECT max(r['snapshot_id']::bigint) AS with_x FROM ducklake.snapshots() AS r \gset
ALTER TABLE upstream_column_history DROP COLUMN x;
CREATE TABLE upstream_column_history_dropped (c integer) USING ducklake;
DROP TABLE upstream_column_history_dropped;
CALL ducklake.recycle_ddb();

SELECT * FROM upstream_column_history;
SELECT * FROM ducklake.time_travel('upstream_column_history'::regclass, :with_x);
SELECT column_name FROM ducklake.ducklake_column
WHERE table_id = (SELECT table_id FROM ducklake.ducklake_table
                  WHERE table_name = 'upstream_column_history' AND end_snapshot IS NULL)
  AND begin_snapshot <= :with_x AND (end_snapshot > :with_x OR end_snapshot IS NULL)
ORDER BY column_order;

DROP TABLE upstream_column_history;
