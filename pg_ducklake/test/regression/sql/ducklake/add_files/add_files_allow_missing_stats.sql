-- Upstream: test/sql/add_files/add_files_allow_missing_stats.test
-- Skip: the STRUCT, list-of-STRUCT and GEOMETRY cases need column types without PostgreSQL DDL.
-- A column missing from an added file does not leave the table statistics too narrow.
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_missing_stats
\! mkdir -p /tmp/pg_ducklake_testdata/upstream_add_missing_stats

-- missing columns without a default read as NULL
CREATE TABLE upstream_add_missing_stats (id integer, name text) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_add_missing_stats'::regclass);
INSERT INTO upstream_add_missing_stats VALUES (1, 'a');
SELECT ducklake.raw_query($$
  COPY (SELECT 100::INTEGER AS id) TO '/tmp/pg_ducklake_testdata/upstream_add_missing_stats/id_only.parquet' $$);
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_missing_stats',
    '/tmp/pg_ducklake_testdata/upstream_add_missing_stats/id_only.parquet', schema => 'public', allow_missing => true) $$);
SELECT count(*) FROM upstream_add_missing_stats WHERE name IS NULL;
SELECT count(*) FROM upstream_add_missing_stats WHERE name IS NOT NULL;

-- a missing column reads as its default
CREATE TABLE upstream_add_missing_stats_d (id integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_add_missing_stats_d'::regclass);
ALTER TABLE upstream_add_missing_stats_d ADD COLUMN c integer DEFAULT 5;
INSERT INTO upstream_add_missing_stats_d VALUES (2, 10);
SELECT ducklake.raw_query($$
  CALL ducklake_add_data_files('pgducklake', 'upstream_add_missing_stats_d',
    '/tmp/pg_ducklake_testdata/upstream_add_missing_stats/id_only.parquet', schema => 'public', allow_missing => true) $$);
SELECT count(*) FROM upstream_add_missing_stats_d WHERE c < 8;
SELECT id, c FROM upstream_add_missing_stats_d ORDER BY id;

DROP TABLE upstream_add_missing_stats, upstream_add_missing_stats_d;
DELETE FROM ducklake.ducklake_metadata
WHERE key = 'data_inlining_row_limit' AND scope = 'table';
\! rm -rf /tmp/pg_ducklake_testdata/upstream_add_missing_stats
