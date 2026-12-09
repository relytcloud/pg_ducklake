-- Upstream: test/sql/delete/transaction_local_delete_files.test
-- Delete files written in a transaction, on some of the files of a table or on its new files.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_txn_local_delete_files (i integer) USING ducklake;
INSERT INTO upstream_txn_local_delete_files SELECT i FROM generate_series(0, 99) AS g(i);
INSERT INTO upstream_txn_local_delete_files SELECT i FROM generate_series(100, 199) AS g(i);
SELECT ducklake.raw_query($$
    SET VARIABLE upstream_table_dir = (
        SELECT regexp_replace(data_file, '[^/]*$', '')
        FROM ducklake_list_files('pgducklake', 'upstream_txn_local_delete_files', schema => 'public') LIMIT 1)
$$);
-- Only the first file gets a delete file in this transaction.
BEGIN;
DELETE FROM upstream_txn_local_delete_files WHERE i < 50;
SELECT count(*), sum(i) FROM upstream_txn_local_delete_files;
COMMIT;
-- A new file loses its rows in two deletes: the file and its delete file are removed.
BEGIN;
INSERT INTO upstream_txn_local_delete_files SELECT i FROM generate_series(1000, 1019) AS g(i);
DELETE FROM upstream_txn_local_delete_files WHERE i >= 1000 AND i < 1010;
SELECT count(*), sum(i) FROM upstream_txn_local_delete_files WHERE i >= 1000;
DELETE FROM upstream_txn_local_delete_files WHERE i >= 1010;
SELECT count(*), sum(i) FROM upstream_txn_local_delete_files;
COMMIT;
SELECT count(*), sum(i) FROM upstream_txn_local_delete_files;
SELECT * FROM ducklake.query($$
    SELECT count(*) AS files, count(*) FILTER (WHERE file LIKE '%-delete.%') AS delete_files
    FROM glob(getvariable('upstream_table_dir') || '*')
$$);
SELECT ducklake.raw_query($$ RESET VARIABLE upstream_table_dir $$);
DROP TABLE upstream_txn_local_delete_files;
