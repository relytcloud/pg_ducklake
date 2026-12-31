-- Upstream: test/sql/compaction/compaction_twice_in_transaction.test
-- A second compaction in the same transaction skips the files the first one compacted.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_ctit_t1 (id integer) USING ducklake;
INSERT INTO upstream_ctit_t1 VALUES (1);
INSERT INTO upstream_ctit_t1 VALUES (2);
SELECT max(snapshot_id) AS two_rows FROM ducklake.ducklake_snapshot \gset
INSERT INTO upstream_ctit_t1 VALUES (3);
-- merge adjacent files twice
BEGIN;
SELECT * FROM ducklake.merge_adjacent_files('upstream_ctit_t1'::regclass);
SELECT count(*) FROM ducklake.merge_adjacent_files('upstream_ctit_t1'::regclass);
SELECT count(*) FROM ducklake.merge_adjacent_files() AS r WHERE r['table_name'] = 'upstream_ctit_t1';
COMMIT;
SELECT id FROM upstream_ctit_t1 ORDER BY id;
SELECT r['id'] AS id FROM ducklake.time_travel('upstream_ctit_t1', :two_rows) AS r ORDER BY 1;
SELECT count(*) FROM ducklake.list_files('upstream_ctit_t1'::regclass);
-- rewrite data files twice
CREATE TABLE upstream_ctit_t2 (id integer) USING ducklake;
INSERT INTO upstream_ctit_t2 VALUES (1), (2), (3), (4);
DELETE FROM upstream_ctit_t2 WHERE id = 1;
BEGIN;
SELECT * FROM ducklake.query($$
    SELECT files_processed, files_created
    FROM ducklake_rewrite_data_files('pgducklake', 'upstream_ctit_t2', schema => 'public', delete_threshold => 0.0)
$$);
SELECT * FROM ducklake.query($$
    SELECT count(*) FROM ducklake_rewrite_data_files('pgducklake', 'upstream_ctit_t2', schema => 'public', delete_threshold => 0.0)
$$);
COMMIT;
SELECT id FROM upstream_ctit_t2 ORDER BY id;
SELECT count(*) FROM ducklake.list_files('upstream_ctit_t2'::regclass);
-- two compactions of the same files in one statement
CREATE TABLE upstream_ctit_t3 (id integer) USING ducklake;
INSERT INTO upstream_ctit_t3 VALUES (1);
INSERT INTO upstream_ctit_t3 VALUES (2);
SELECT * FROM ducklake.query($$
    SELECT count(*) FROM (
        SELECT * FROM ducklake_merge_adjacent_files('pgducklake', 'upstream_ctit_t3', schema => 'public')
        UNION ALL
        SELECT * FROM ducklake_merge_adjacent_files('pgducklake', 'upstream_ctit_t3', schema => 'public')
    )
$$);
SELECT id FROM upstream_ctit_t3 ORDER BY id;
SELECT count(*) FROM ducklake.list_files('upstream_ctit_t3'::regclass);
-- the second compaction wrote no file that the catalog does not know
SELECT regexp_replace(r['data_file']::text, '/[^/]*$', '') AS t3_dir FROM ducklake.list_files('upstream_ctit_t3'::regclass) AS r \gset
SELECT format('SELECT file FROM glob(%L)', :'t3_dir' || '/*.parquet') AS q \gset
SELECT count(*) AS unknown_files FROM ducklake.query(:'q') AS g
WHERE regexp_replace(g['file']::text, '^.*/', '') NOT IN (
    SELECT regexp_replace(path, '^.*/', '') FROM ducklake.ducklake_data_file
    UNION ALL
    SELECT regexp_replace(path, '^.*/', '') FROM ducklake.ducklake_files_scheduled_for_deletion);
-- a second merge with other options still merges the files the first one left
CREATE TABLE upstream_ctit_t4 (id integer, s text) USING ducklake;
INSERT INTO upstream_ctit_t4 SELECT i, 'small' FROM generate_series(0, 9) AS g(i);
INSERT INTO upstream_ctit_t4 SELECT i + 10, 'small' FROM generate_series(0, 9) AS g(i);
INSERT INTO upstream_ctit_t4 SELECT i + 100, repeat('medium', 100) FROM generate_series(0, 99) AS g(i);
INSERT INTO upstream_ctit_t4 SELECT i + 200, repeat('medium', 100) FROM generate_series(0, 99) AS g(i);
BEGIN;
SELECT * FROM ducklake.query($$
    SELECT files_processed FROM ducklake_merge_adjacent_files('pgducklake', 'upstream_ctit_t4', schema => 'public', max_file_size => 1000)
$$);
SELECT * FROM ducklake.query($$
    SELECT files_processed FROM ducklake_merge_adjacent_files('pgducklake', 'upstream_ctit_t4', schema => 'public')
$$);
COMMIT;
SELECT count(*), count(DISTINCT id) FROM upstream_ctit_t4;
SELECT count(*) FROM ducklake.list_files('upstream_ctit_t4'::regclass);
DROP TABLE upstream_ctit_t1, upstream_ctit_t2, upstream_ctit_t3, upstream_ctit_t4;
