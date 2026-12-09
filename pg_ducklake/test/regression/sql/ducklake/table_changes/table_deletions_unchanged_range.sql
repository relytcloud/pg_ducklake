-- Upstream: test/sql/table_changes/table_deletions_unchanged_range.test
-- The flushed inlined-delete tables of the upstream test are omitted.
CREATE TABLE upstream_td_range_t (i integer) USING ducklake;
CREATE TABLE upstream_td_range_u (i integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_td_range_t'::regclass);
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_td_range_u'::regclass);
SELECT max(snapshot_id) + 1 AS first FROM ducklake.ducklake_snapshot \gset
-- three data files, each followed by a delete of one of its rows
INSERT INTO upstream_td_range_t SELECT g FROM generate_series(0, 9) AS g;
DELETE FROM upstream_td_range_t WHERE i = 0;
INSERT INTO upstream_td_range_t SELECT g FROM generate_series(10, 19) AS g;
DELETE FROM upstream_td_range_t WHERE i = 10;
INSERT INTO upstream_td_range_t SELECT g FROM generate_series(20, 29) AS g;
DELETE FROM upstream_td_range_t WHERE i = 20;
-- a second delete in the first data file
DELETE FROM upstream_td_range_t WHERE i = 1;
SELECT max(snapshot_id) AS last_delete FROM ducklake.ducklake_snapshot \gset
-- a snapshot that only changes another table
INSERT INTO upstream_td_range_u VALUES (1);
SELECT max(snapshot_id) AS other FROM ducklake.ducklake_snapshot \gset
SELECT ducklake.raw_query($$ CALL truncate_duckdb_logs() $$);
SELECT ducklake.raw_query($$ CALL enable_logging('FileSystem', storage => 'memory') $$);
SELECT count(*) FROM ducklake.table_deletions('upstream_td_range_t'::regclass, :other, :other);
SELECT count(*) FROM ducklake.table_changes('upstream_td_range_t'::regclass, :other, :other);
SELECT ducklake.raw_query($$ CALL disable_logging() $$);
SELECT * FROM ducklake.query($$ SELECT count(*) AS data_files_opened FROM duckdb_logs WHERE message LIKE '%.parquet%' OR message LIKE '%.puffin%' $$);
SELECT ducklake.raw_query($$ CALL truncate_duckdb_logs() $$);
SELECT array_agg(r['i']::integer ORDER BY r['i']::integer)
FROM ducklake.table_deletions('upstream_td_range_t'::regclass, :last_delete, :other) AS r;
SELECT array_agg(r['i']::integer ORDER BY r['i']::integer)
FROM ducklake.table_deletions('upstream_td_range_t'::regclass, :first, :other) AS r;
DROP TABLE upstream_td_range_t, upstream_td_range_u;
