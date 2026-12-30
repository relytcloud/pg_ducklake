-- Upstream: test/sql/delete/preserve_external_transaction_local_files.test
-- Transaction-local drops of externally registered files preserve the files on disk.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_preserve_external_delete (id integer, payload text) USING ducklake;
SELECT ducklake.raw_query($$
    COPY (SELECT 1 AS id, 'a' AS payload UNION ALL SELECT 2, 'b' UNION ALL SELECT 3, 'c')
    TO '/tmp/pg_ducklake_testdata/upstream_preserve_external_delete.parquet'
$$);
\set QUIET off
BEGIN;
SELECT ducklake.raw_query($$
    CALL ducklake_add_data_files('pgducklake', 'upstream_preserve_external_delete',
        '/tmp/pg_ducklake_testdata/upstream_preserve_external_delete.parquet', schema => 'public')
$$);
SELECT count(*) FROM upstream_preserve_external_delete;
DELETE FROM upstream_preserve_external_delete;
COMMIT;
\set QUIET on
SELECT count(*) FROM upstream_preserve_external_delete;
SELECT * FROM ducklake.query($$
    SELECT count(*) AS rows_on_disk
    FROM read_parquet('/tmp/pg_ducklake_testdata/upstream_preserve_external_delete.parquet')
$$);
SELECT count(*) FROM ducklake.ducklake_data_file WHERE path LIKE '%upstream_preserve_external_delete.parquet';

SELECT ducklake.raw_query($$
    COPY (SELECT 10 AS id, 'x' AS payload UNION ALL SELECT 20, 'y')
    TO '/tmp/pg_ducklake_testdata/upstream_preserve_external_drop.parquet'
$$);
BEGIN;
CREATE TABLE upstream_preserve_external_drop (id integer, payload text) USING ducklake;
SELECT ducklake.raw_query($$
    CALL ducklake_add_data_files('pgducklake', 'upstream_preserve_external_drop',
        '/tmp/pg_ducklake_testdata/upstream_preserve_external_drop.parquet', schema => 'public')
$$);
SELECT count(*) FROM upstream_preserve_external_drop;
DROP TABLE upstream_preserve_external_drop;
SELECT * FROM ducklake.query($$
    SELECT count(*) AS rows_on_disk
    FROM read_parquet('/tmp/pg_ducklake_testdata/upstream_preserve_external_drop.parquet')
$$);
ROLLBACK;
SELECT * FROM ducklake.query($$
    SELECT count(*) AS rows_on_disk
    FROM read_parquet('/tmp/pg_ducklake_testdata/upstream_preserve_external_drop.parquet')
$$);
DROP TABLE upstream_preserve_external_delete;
