-- Upstream: test/sql/delete/parquet_deletion_describe.test
-- On-disk parquet delete-file structure and contents produced by flushing inlined deletions.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CALL ducklake.set_option('write_deletion_vectors', false);
CREATE TABLE upstream_parquet_del_t1 (a integer) USING ducklake;
INSERT INTO upstream_parquet_del_t1 VALUES (1), (2), (3);
DELETE FROM upstream_parquet_del_t1 WHERE a = 2;
SELECT max(snapshot_id) AS v_delete FROM ducklake.ducklake_snapshot \gset
SELECT count(*) >= 0 AS flushed FROM ducklake.flush_inlined_data('upstream_parquet_del_t1'::regclass);
SELECT ducklake.raw_query($$
    SET VARIABLE upstream_delete_glob = (
        SELECT regexp_replace(data_file, '[^/]*$', '') || '*-delete.parquet'
        FROM ducklake_list_files('pgducklake', 'upstream_parquet_del_t1', schema => 'public'))
$$);
SELECT * FROM ducklake.query($$
    SELECT column_name, column_type
    FROM (DESCRIBE SELECT * FROM read_parquet(getvariable('upstream_delete_glob'))) ORDER BY column_name
$$);
SELECT r['pos']::bigint AS pos, r['snapshot']::bigint = :v_delete AS dated_to_delete
FROM ducklake.query($$
    SELECT pos, _ducklake_internal_snapshot_id AS snapshot FROM read_parquet(getvariable('upstream_delete_glob'))
$$) AS r;

-- Deletes over multiple snapshots: each position keeps its own delete snapshot.
CREATE TABLE upstream_parquet_del_t2 (a integer) USING ducklake;
INSERT INTO upstream_parquet_del_t2 VALUES (1), (2), (3), (1), (2), (3), (5), (6);
SELECT max(snapshot_id) AS v_insert FROM ducklake.ducklake_snapshot \gset
DELETE FROM upstream_parquet_del_t2 WHERE a = 2;
DELETE FROM upstream_parquet_del_t2 WHERE a = 1;
DELETE FROM upstream_parquet_del_t2 WHERE a = 5;
DELETE FROM upstream_parquet_del_t2 WHERE a = 6;
SELECT count(*) >= 0 AS flushed FROM ducklake.flush_inlined_data('upstream_parquet_del_t2'::regclass);
SELECT ducklake.raw_query($$
    SET VARIABLE upstream_delete_glob = (
        SELECT regexp_replace(data_file, '[^/]*$', '') || '*-delete.parquet'
        FROM ducklake_list_files('pgducklake', 'upstream_parquet_del_t2', schema => 'public'))
$$);
SELECT r['pos']::bigint AS pos, r['snapshot']::bigint - :v_insert AS deletes_after_insert
FROM ducklake.query($$
    SELECT pos, _ducklake_internal_snapshot_id AS snapshot FROM read_parquet(getvariable('upstream_delete_glob'))
$$) AS r ORDER BY pos;
SELECT ducklake.raw_query($$ RESET VARIABLE upstream_delete_glob $$);
DROP TABLE upstream_parquet_del_t1;
DROP TABLE upstream_parquet_del_t2;
CALL ducklake.set_option('data_inlining_row_limit', 0);
