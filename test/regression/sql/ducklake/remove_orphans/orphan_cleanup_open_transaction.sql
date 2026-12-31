-- Upstream: test/sql/remove_orphans/orphan_cleanup_open_transaction.test
-- Skip: cleanup from a second connection deletes the files of an open transaction; backends share no in-flight file list.
-- Orphan cleanup keeps the files written by the open transaction.

CREATE TABLE upstream_orphan_open (id integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_orphan_open'::regclass);
CALL ducklake.set_option('rewrite_delete_threshold', 0, 'upstream_orphan_open'::regclass);
INSERT INTO upstream_orphan_open VALUES (10), (20);
SELECT o.value || s.path || t.path AS table_dir
FROM ducklake.options() o, ducklake.ducklake_table t JOIN ducklake.ducklake_schema s USING (schema_id)
WHERE o.option_name = 'data_path' AND t.table_name = 'upstream_orphan_open' AND t.end_snapshot IS NULL \gset

-- cleanup in the transaction that wrote data, delete and orphan files
BEGIN;
INSERT INTO upstream_orphan_open VALUES (1), (2), (3);
DELETE FROM upstream_orphan_open WHERE id = 10 OR id = 3;
SELECT ducklake.raw_query(format('COPY (SELECT 42 AS id) TO %L', :'table_dir' || 'orphan.parquet'));
SELECT regexp_replace(r['path']::text, '.*/', '') AS cleaned
FROM ducklake.cleanup_orphaned_files() AS r
WHERE starts_with(r['path']::text, :'table_dir');
COMMIT;
SELECT id FROM upstream_orphan_open ORDER BY id;

-- cleanup after a flush or a rewrite in the same transaction
CREATE TABLE upstream_orphan_open2 (id integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_orphan_open2'::regclass);
INSERT INTO upstream_orphan_open2 VALUES (1), (2);
BEGIN;
SELECT r['rows_flushed']::bigint AS rows_flushed
FROM ducklake.flush_inlined_data('upstream_orphan_open2'::regclass) AS r;
SELECT count(*) FROM ducklake.cleanup_orphaned_files() AS r
WHERE r['path']::text LIKE '%upstream_orphan_open%';
COMMIT;
BEGIN;
SELECT count(*) AS rewritten FROM ducklake.rewrite_data_files('upstream_orphan_open'::regclass);
SELECT count(*) FROM ducklake.cleanup_orphaned_files() AS r
WHERE r['path']::text LIKE '%upstream_orphan_open%';
COMMIT;
SELECT id FROM upstream_orphan_open2 ORDER BY id;
SELECT id FROM upstream_orphan_open ORDER BY id;

-- cleanup after adding a file of the data path in the same transaction
SELECT ducklake.raw_query(format('COPY (SELECT 30 AS id) TO %L', :'table_dir' || 'added.parquet'));
BEGIN;
SELECT ducklake.raw_query(format(
  'CALL ducklake_add_data_files(''pgducklake'', ''upstream_orphan_open'', %L, schema => ''public'')',
  :'table_dir' || 'added.parquet'));
SELECT count(*) FROM ducklake.cleanup_orphaned_files() AS r
WHERE r['path']::text LIKE '%upstream_orphan_open%';
COMMIT;
SELECT id FROM upstream_orphan_open ORDER BY id;

-- a rollback keeps an added file
SELECT ducklake.raw_query(format('COPY (SELECT 50 AS id) TO %L', :'table_dir' || 'rolled_back.parquet'));
BEGIN;
SELECT ducklake.raw_query(format(
  'CALL ducklake_add_data_files(''pgducklake'', ''upstream_orphan_open'', %L, schema => ''public'')',
  :'table_dir' || 'rolled_back.parquet'));
ROLLBACK;
SELECT count(*) FROM pg_ls_dir(:'table_dir') AS f WHERE f = 'rolled_back.parquet';

SELECT count(*) AS cleaned FROM ducklake.cleanup_orphaned_files() AS r
WHERE r['path']::text LIKE '%upstream_orphan_open%';
DROP TABLE upstream_orphan_open, upstream_orphan_open2;
DELETE FROM ducklake.ducklake_metadata
WHERE key IN ('data_inlining_row_limit', 'rewrite_delete_threshold') AND scope = 'table';
