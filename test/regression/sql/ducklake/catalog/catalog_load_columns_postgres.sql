-- Upstream: test/sql/catalog/catalog_load_columns_postgres.test
-- Skip: the PostgresQueryLog of the postgres_scanner backend does not exist; metadata is read through SPI.
-- A reloaded catalog keeps the columns of the latest and of an older snapshot apart.

CREATE TABLE upstream_load_columns (a integer, b integer) USING ducklake;
INSERT INTO upstream_load_columns VALUES (1, 2);
ALTER TABLE upstream_load_columns ADD COLUMN x integer;
SELECT max(r['snapshot_id']::bigint) AS with_x FROM ducklake.snapshots() AS r \gset
ALTER TABLE upstream_load_columns DROP COLUMN b;
CALL ducklake.recycle_ddb();

SELECT * FROM upstream_load_columns;
SELECT * FROM ducklake.time_travel('upstream_load_columns'::regclass, :with_x);
SELECT * FROM ducklake.query($$ SELECT column_name FROM (DESCRIBE pgducklake.public.upstream_load_columns) $$);

DROP TABLE upstream_load_columns;
