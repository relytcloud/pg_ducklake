-- Upstream: test/sql/stats/commit_reads_written_table_stats.test
-- Skip: the metadata catalog is read through SPI, which leaves no DuckDB QueryLog to inspect the stats reads in.
-- Commits that write or alter several tables keep the stats of every table of the lake right.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_commit_stats_t0 (i integer) USING ducklake;
INSERT INTO upstream_commit_stats_t0 VALUES (0);
CREATE TABLE upstream_commit_stats_t1 (i integer) USING ducklake;
INSERT INTO upstream_commit_stats_t1 VALUES (1);
CREATE TABLE upstream_commit_stats_t2 (i integer) USING ducklake;
INSERT INTO upstream_commit_stats_t2 VALUES (2);
CREATE TABLE upstream_commit_stats_t3 (i integer) USING ducklake;
INSERT INTO upstream_commit_stats_t3 VALUES (3);
CREATE TABLE upstream_commit_stats_t4 (i integer) USING ducklake;
INSERT INTO upstream_commit_stats_t4 VALUES (4);
CALL ducklake.recycle_ddb();
INSERT INTO upstream_commit_stats_t2 VALUES (20);
-- A commit that writes three tables.
BEGIN;
INSERT INTO upstream_commit_stats_t0 VALUES (100);
INSERT INTO upstream_commit_stats_t1 VALUES (100);
INSERT INTO upstream_commit_stats_t3 VALUES (100);
COMMIT;
-- Commits that alter tables.
BEGIN;
INSERT INTO upstream_commit_stats_t0 VALUES (200);
ALTER TABLE upstream_commit_stats_t1 ADD COLUMN j integer;
ALTER TABLE upstream_commit_stats_t3 ADD COLUMN j integer;
COMMIT;
ALTER TABLE upstream_commit_stats_t4 ADD COLUMN j integer;
SELECT sum(i) FROM upstream_commit_stats_t2;
SELECT * FROM ducklake.query($$
  SELECT table_name, estimated_size FROM duckdb_tables()
  WHERE database_name = 'pgducklake' AND table_name LIKE 'upstream_commit_stats_t%'
  ORDER BY table_name $$);
SELECT t.table_name, s.record_count, s.next_row_id
FROM ducklake.ducklake_table_stats s JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name LIKE 'upstream_commit_stats_t%' AND t.end_snapshot IS NULL
ORDER BY t.table_name;
DROP TABLE upstream_commit_stats_t0, upstream_commit_stats_t1, upstream_commit_stats_t2,
  upstream_commit_stats_t3, upstream_commit_stats_t4;
CALL ducklake.set_option('data_inlining_row_limit', 0);
