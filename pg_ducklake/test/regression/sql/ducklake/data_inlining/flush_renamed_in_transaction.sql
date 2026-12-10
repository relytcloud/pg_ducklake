-- Upstream: test/sql/data_inlining/flush_renamed_in_transaction.test
CALL ducklake.set_option('data_inlining_row_limit', 5);
CREATE TABLE upstream_flush_ren_txn (i integer) USING ducklake;
INSERT INTO upstream_flush_ren_txn VALUES (1), (2);
BEGIN;
ALTER TABLE upstream_flush_ren_txn RENAME TO upstream_flush_ren_txn2;
SELECT r['table_name']::text AS table_name, r['rows_flushed']::bigint AS rows_flushed
FROM ducklake.flush_inlined_data() AS r WHERE r['table_name']::text LIKE 'upstream_flush_ren_txn%';
ROLLBACK;
SELECT count(*) AS data_files FROM ducklake.list_files('upstream_flush_ren_txn'::regclass);
INSERT INTO upstream_flush_ren_txn VALUES (3);
BEGIN;
ALTER TABLE upstream_flush_ren_txn RENAME TO upstream_flush_ren_txn2;
CALL ducklake.set_sort('upstream_flush_ren_txn2'::regclass, 'i DESC');
SELECT r['schema_name']::text AS schema_name, r['table_name']::text AS table_name, r['rows_flushed']::bigint AS rows_flushed
FROM ducklake.flush_inlined_data('upstream_flush_ren_txn2'::regclass) AS r;
COMMIT;
SELECT i FROM upstream_flush_ren_txn2 ORDER BY ducklake.file_row_number();
SELECT count(*) AS data_files FROM ducklake.list_files('upstream_flush_ren_txn2'::regclass);

-- a compaction cannot commit with the rename, but fails at commit with the reason
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_flush_ren_m (i integer) USING ducklake;
INSERT INTO upstream_flush_ren_m SELECT i FROM generate_series(0, 9) AS g(i);
INSERT INTO upstream_flush_ren_m SELECT i FROM generate_series(10, 19) AS g(i);
BEGIN;
ALTER TABLE upstream_flush_ren_m RENAME TO upstream_flush_ren_m2;
SELECT r['files_processed']::bigint AS files_processed
FROM ducklake.merge_adjacent_files('upstream_flush_ren_m2'::regclass) AS r;
COMMIT;
\c -
SELECT count(*), sum(i) FROM upstream_flush_ren_m;
SELECT count(*) AS data_files FROM ducklake.list_files('upstream_flush_ren_m'::regclass);
DROP TABLE upstream_flush_ren_txn2, upstream_flush_ren_m;
