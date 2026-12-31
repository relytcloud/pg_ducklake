-- Upstream: test/sql/metadata/duckdb_tables_record_counts.test
-- Omitted: the DuckLakeMetadata query-count log (metadata is read through SPI) and a second attached catalog.
CREATE TABLE upstream_dt_counts_empty (i integer) USING ducklake;
CREATE TABLE upstream_dt_counts_small USING ducklake AS SELECT g AS i FROM generate_series(0, 2) AS g;
CREATE TABLE upstream_dt_counts_large USING ducklake AS SELECT g AS i FROM generate_series(0, 9999) AS g;
SELECT * FROM ducklake.query($$
  SELECT table_name, estimated_size FROM duckdb_tables()
  WHERE database_name = 'pgducklake' AND table_name LIKE 'upstream_dt_counts_%' ORDER BY table_name $$);
SELECT * FROM ducklake.query($$
  SELECT count(*) AS shown FROM (SHOW ALL TABLES) WHERE database = 'pgducklake' AND name LIKE 'upstream_dt_counts_%' $$);
INSERT INTO upstream_dt_counts_empty VALUES (1), (2);
SELECT * FROM ducklake.query($$
  SELECT table_name, estimated_size FROM duckdb_tables()
  WHERE database_name = 'pgducklake' AND table_name LIKE 'upstream_dt_counts_%' ORDER BY table_name $$);
TRUNCATE upstream_dt_counts_large;
SELECT * FROM ducklake.query($$
  SELECT table_name, estimated_size FROM duckdb_tables()
  WHERE database_name = 'pgducklake' AND table_name LIKE 'upstream_dt_counts_%' ORDER BY table_name $$);
BEGIN;
INSERT INTO upstream_dt_counts_empty VALUES (3);
CREATE TABLE upstream_dt_counts_local USING ducklake AS SELECT 1 AS i;
SELECT * FROM ducklake.query($$
  SELECT table_name, estimated_size FROM duckdb_tables()
  WHERE database_name = 'pgducklake' AND table_name LIKE 'upstream_dt_counts_%' ORDER BY table_name $$);
ROLLBACK;
SELECT * FROM ducklake.query($$
  SELECT table_name, estimated_size FROM duckdb_tables()
  WHERE database_name = 'pgducklake' AND table_name LIKE 'upstream_dt_counts_%' ORDER BY table_name $$);
INSERT INTO upstream_dt_counts_large SELECT g FROM generate_series(0, 9999) AS g;
SELECT * FROM ducklake.query($$
  SELECT estimated_size FROM duckdb_tables() WHERE database_name = 'pgducklake' AND table_name = 'upstream_dt_counts_large' $$);
DROP TABLE upstream_dt_counts_empty, upstream_dt_counts_small, upstream_dt_counts_large;
