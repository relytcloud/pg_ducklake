-- Upstream: test/sql/remove_orphans/puffin_orphan.test
-- Orphan cleanup discovers orphaned Puffin deletion-vector files.

CREATE TABLE upstream_puffin_orphan (i integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_puffin_orphan'::regclass);
CALL ducklake.set_option('write_deletion_vectors', true, 'upstream_puffin_orphan'::regclass);
INSERT INTO upstream_puffin_orphan SELECT g FROM generate_series(0, 99) AS g;
DELETE FROM upstream_puffin_orphan WHERE i < 10;
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_puffin_orphan' AND end_snapshot IS NULL \gset
SELECT DISTINCT format FROM ducklake.ducklake_delete_file WHERE table_id = :tid AND end_snapshot IS NULL;

SELECT r['delete_file']::text AS live_puffin,
       regexp_replace(r['delete_file']::text, '[^/]*$', '') AS table_dir
FROM ducklake.list_files('upstream_puffin_orphan'::regclass) AS r
WHERE r['delete_file']::text IS NOT NULL LIMIT 1 \gset
-- Copy a live deletion vector byte-for-byte to a path that is not referenced by metadata.
SELECT ducklake.raw_query(format('COPY (SELECT content FROM read_blob(%L)) TO %L (FORMAT BLOB)',
                                 :'live_puffin', :'table_dir' || 'orphan-delete.puffin'));
SELECT regexp_replace(r['path']::text, '.*/', '') AS cleaned
FROM ducklake.cleanup_orphaned_files() AS r
WHERE starts_with(r['path']::text, :'table_dir');
SELECT count(*) FROM pg_ls_dir(:'table_dir') AS f WHERE f = 'orphan-delete.puffin';
SELECT count(*) FROM pg_ls_dir(:'table_dir') AS f WHERE :'table_dir' || f = :'live_puffin';
SELECT count(*) FROM upstream_puffin_orphan;

DROP TABLE upstream_puffin_orphan;
DELETE FROM ducklake.ducklake_metadata
WHERE key IN ('data_inlining_row_limit', 'write_deletion_vectors') AND scope = 'table';
