-- Upstream: test/sql/issues/issue_852_cache_growth.test
-- ducklake_expire_snapshots releases the cache entries of expired snapshots.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TEMP TABLE upstream_issue_852_mem (label text PRIMARY KEY, bytes bigint);
CREATE FUNCTION upstream_issue_852_cache() RETURNS bigint LANGUAGE sql AS $$
    SELECT r['memory_usage_bytes']::bigint
    FROM ducklake.query('SELECT memory_usage_bytes FROM duckdb_memory() WHERE tag = ''OBJECT_CACHE''') AS r
$$;
-- Schema cache entries are invalidated on every DDL commit, so schema churn does not grow the cache unboundedly.
CREATE TABLE upstream_issue_852_anchor (id integer) USING ducklake;
SELECT * FROM upstream_issue_852_anchor LIMIT 0;
INSERT INTO upstream_issue_852_mem SELECT 'schema_baseline', upstream_issue_852_cache();
CREATE TABLE upstream_issue_852_stage_0 (id integer) USING ducklake;
SELECT * FROM upstream_issue_852_anchor LIMIT 0;
DROP TABLE upstream_issue_852_stage_0;
SELECT * FROM upstream_issue_852_anchor LIMIT 0;
CREATE TABLE upstream_issue_852_stage_1 (id integer) USING ducklake;
SELECT * FROM upstream_issue_852_anchor LIMIT 0;
DROP TABLE upstream_issue_852_stage_1;
SELECT * FROM upstream_issue_852_anchor LIMIT 0;
CREATE TABLE upstream_issue_852_stage_2 (id integer) USING ducklake;
SELECT * FROM upstream_issue_852_anchor LIMIT 0;
DROP TABLE upstream_issue_852_stage_2;
SELECT * FROM upstream_issue_852_anchor LIMIT 0;
SELECT upstream_issue_852_cache() <= bytes * 2 AS bounded FROM upstream_issue_852_mem WHERE label = 'schema_baseline';
SELECT * FROM ducklake.query($$
    SELECT count(*) > 0 AS would_expire
    FROM ducklake_expire_snapshots('pgducklake', dry_run => true, older_than => now())
$$);
SELECT ducklake.raw_query($$ CHECKPOINT $$);
SELECT * FROM ducklake.query($$
    SELECT count(*) > 0 AS expired FROM ducklake_expire_snapshots('pgducklake', older_than => now())
$$);

-- Table stats cache entries.
SELECT format('CREATE TABLE upstream_issue_852_wide (%s) USING ducklake',
              string_agg(format('col_%s integer', i), ', ' ORDER BY i)) AS create_wide
FROM generate_series(0, 31) AS i \gset
:create_wide;
INSERT INTO upstream_issue_852_wide (col_0) VALUES (1);
INSERT INTO upstream_issue_852_mem SELECT 'stats_baseline', upstream_issue_852_cache();
SELECT col_0 FROM upstream_issue_852_wide WHERE col_0 = 1;
SELECT upstream_issue_852_cache() > bytes AS grew FROM upstream_issue_852_mem WHERE label = 'stats_baseline';
INSERT INTO upstream_issue_852_mem SELECT 'post_first_stats', upstream_issue_852_cache();
INSERT INTO upstream_issue_852_wide (col_0) VALUES (2);
SELECT col_0 FROM upstream_issue_852_wide WHERE col_0 = 2;
SELECT upstream_issue_852_cache() > bytes AS grew FROM upstream_issue_852_mem WHERE label = 'post_first_stats';
INSERT INTO upstream_issue_852_mem SELECT 'stats_post_churn', upstream_issue_852_cache();
SELECT * FROM ducklake.query($$
    SELECT count(*) > 0 AS would_expire
    FROM ducklake_expire_snapshots('pgducklake', dry_run => true, older_than => now())
$$);
SELECT upstream_issue_852_cache() >= bytes AS dry_run_keeps_cache
FROM upstream_issue_852_mem WHERE label = 'stats_post_churn';
SELECT * FROM ducklake.query($$
    SELECT count(*) > 0 AS expired FROM ducklake_expire_snapshots('pgducklake', older_than => now())
$$);
SELECT upstream_issue_852_cache() < bytes AS expire_releases_cache
FROM upstream_issue_852_mem WHERE label = 'stats_post_churn';

-- Name map cache entries.
CREATE TABLE upstream_issue_852_to_drop (col_0 integer, col_1 text) USING ducklake;
SELECT table_id AS drop_id FROM ducklake.ducklake_table
WHERE table_name = 'upstream_issue_852_to_drop' AND end_snapshot IS NULL \gset
SELECT ducklake.raw_query($$
    COPY (SELECT 42 AS col_0, 'duck' AS col_1) TO '/tmp/pg_ducklake_testdata/upstream_issue_852_name_map.parquet'
$$);
SELECT ducklake.raw_query($$
    CALL ducklake_add_data_files('pgducklake', 'upstream_issue_852_to_drop',
        '/tmp/pg_ducklake_testdata/upstream_issue_852_name_map.parquet', schema => 'public')
$$);
SELECT * FROM upstream_issue_852_to_drop;
SELECT max(snapshot_id) AS name_map_snapshot FROM ducklake.ducklake_snapshot \gset
SELECT count(*) > 0 AS has_column_mapping FROM ducklake.ducklake_column_mapping WHERE table_id = :drop_id;
SELECT count(*) > 0 AS has_name_mapping
FROM ducklake.ducklake_name_mapping n JOIN ducklake.ducklake_column_mapping m USING (mapping_id)
WHERE m.table_id = :drop_id;
DROP TABLE upstream_issue_852_to_drop;
BEGIN;
SELECT * FROM ducklake.query($$
    SELECT count(*) > 0 AS expired FROM ducklake_expire_snapshots('pgducklake', older_than => now())
$$);
ROLLBACK;
SELECT r['col_0']::integer AS col_0, r['col_1']::text AS col_1
FROM ducklake.time_travel('public', 'upstream_issue_852_to_drop', :name_map_snapshot) AS r;
SELECT * FROM ducklake.query($$
    SELECT count(*) > 0 AS would_expire
    FROM ducklake_expire_snapshots('pgducklake', dry_run => true, older_than => now())
$$);
SELECT count(*) > 0 AS has_column_mapping FROM ducklake.ducklake_column_mapping WHERE table_id = :drop_id;
SELECT * FROM ducklake.query($$
    SELECT count(*) > 0 AS expired FROM ducklake_expire_snapshots('pgducklake', older_than => now())
$$);
SELECT count(*) FROM ducklake.ducklake_column_mapping WHERE table_id = :drop_id;
SELECT count(*) FROM ducklake.ducklake_name_mapping n
WHERE NOT EXISTS (SELECT 1 FROM ducklake.ducklake_column_mapping m WHERE m.mapping_id = n.mapping_id);
SELECT count(*) = 1 AS one_snapshot_left FROM ducklake.snapshots();
DROP FUNCTION upstream_issue_852_cache;
DROP TABLE upstream_issue_852_mem;
DROP TABLE upstream_issue_852_anchor;
DROP TABLE upstream_issue_852_wide;
