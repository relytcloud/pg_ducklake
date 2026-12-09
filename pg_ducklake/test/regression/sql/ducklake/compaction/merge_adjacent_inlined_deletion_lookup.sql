-- Upstream: test/sql/compaction/merge_adjacent_inlined_deletion_lookup.test
-- Merging adjacent files skips the files that have inlined deletions.
-- Skip: the DuckLakeMetadata query log is not exposed; 20 partitions stand in for upstream's 300.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_maidl_t (id integer, p integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 1, 'upstream_maidl_t'::regclass);
CALL ducklake.set_partition('upstream_maidl_t'::regclass, 'p');
INSERT INTO upstream_maidl_t SELECT i, i % 20 FROM generate_series(0, 39) AS g(i);
SELECT count(*) FROM ducklake.list_files('upstream_maidl_t'::regclass);
-- every file has one deleted row
DELETE FROM upstream_maidl_t WHERE id < 20;
SELECT count(*) FROM ducklake.merge_adjacent_files('upstream_maidl_t'::regclass);
INSERT INTO upstream_maidl_t SELECT i, i % 20 FROM generate_series(40, 79) AS g(i);
INSERT INTO upstream_maidl_t SELECT i, i % 20 FROM generate_series(80, 119) AS g(i);
-- only the two new files in each partition merge
SELECT * FROM ducklake.query($$
    SELECT sum(files_processed) AS files_processed, sum(files_created) AS files_created
    FROM ducklake_merge_adjacent_files('pgducklake', 'upstream_maidl_t', schema => 'public')
$$);
SELECT count(*) FROM ducklake.list_files('upstream_maidl_t'::regclass);
SELECT count(*), sum(id), count(*) FILTER (WHERE id < 20) FROM upstream_maidl_t;
DROP TABLE upstream_maidl_t;
