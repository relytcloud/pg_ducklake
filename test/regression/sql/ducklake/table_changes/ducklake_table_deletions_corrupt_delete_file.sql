-- Upstream: test/sql/table_changes/ducklake_table_deletions_corrupt_delete_file.test
-- the delete file of a partial delete
CREATE TABLE upstream_corrupt_del_t (i integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_corrupt_del_t'::regclass);
CALL ducklake.set_option('write_deletion_vectors', false, 'upstream_corrupt_del_t'::regclass);
INSERT INTO upstream_corrupt_del_t SELECT g FROM generate_series(0, 9) AS g;
DELETE FROM upstream_corrupt_del_t WHERE i = 0;
SELECT max(snapshot_id) AS delete_snapshot FROM ducklake.ducklake_snapshot \gset
SELECT r['rowid'] AS rowid, r['i'] AS i
FROM ducklake.table_deletions('upstream_corrupt_del_t'::regclass, :delete_snapshot, :delete_snapshot) AS r;
SELECT r['delete_file'] AS delete_path FROM ducklake.list_files('upstream_corrupt_del_t'::regclass) AS r \gset
SELECT ducklake.raw_query(format($$ COPY (SELECT 'f' AS file_path, 100::BIGINT AS pos) TO %L (FORMAT PARQUET) $$, :'delete_path'));
-- the message names both file paths
\set VERBOSITY sqlstate
SELECT r['rowid'] AS rowid, r['i'] AS i
FROM ducklake.table_deletions('upstream_corrupt_del_t'::regclass, :delete_snapshot, :delete_snapshot) AS r;
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%is out of range for data file%' AS out_of_range_error;

-- the delete file that precedes a full file delete
CREATE TABLE upstream_corrupt_del_t2 (i integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_corrupt_del_t2'::regclass);
CALL ducklake.set_option('write_deletion_vectors', false, 'upstream_corrupt_del_t2'::regclass);
INSERT INTO upstream_corrupt_del_t2 SELECT g FROM generate_series(0, 9) AS g;
DELETE FROM upstream_corrupt_del_t2 WHERE i = 0;
SELECT max(snapshot_id) AS first_delete FROM ducklake.ducklake_snapshot \gset
DELETE FROM upstream_corrupt_del_t2 WHERE i = 1;
SELECT max(snapshot_id) AS second_delete FROM ducklake.ducklake_snapshot \gset
SELECT r['delete_file'] AS delete_path FROM ducklake.list_files('upstream_corrupt_del_t2'::regclass) AS r \gset
DELETE FROM upstream_corrupt_del_t2;
SELECT max(snapshot_id) AS file_delete FROM ducklake.ducklake_snapshot \gset
-- the rows that the delete file already deleted are not part of the full file delete
SELECT count(*), min(r['i']::integer)
FROM ducklake.table_deletions('upstream_corrupt_del_t2'::regclass, :file_delete, :file_delete) AS r;
SELECT ducklake.raw_query(format($$
  COPY (SELECT * FROM (VALUES ('f', 0::BIGINT, %s::BIGINT), ('f', 1::BIGINT, %s::BIGINT), ('f', 100::BIGINT, %s::BIGINT))
        v(file_path, pos, _ducklake_internal_snapshot_id))
  TO %L (FORMAT PARQUET) $$, :first_delete, :second_delete, :second_delete, :'delete_path'));
\set VERBOSITY sqlstate
SELECT count(*), min(r['i']::integer)
FROM ducklake.table_deletions('upstream_corrupt_del_t2'::regclass, :file_delete, :file_delete) AS r;
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%is out of range for data file%' AS out_of_range_error;
DROP TABLE upstream_corrupt_del_t, upstream_corrupt_del_t2;
