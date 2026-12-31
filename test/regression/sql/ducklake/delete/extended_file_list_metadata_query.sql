-- Upstream: test/sql/delete/extended_file_list_metadata_query.test
-- Deletes prune files through the PostgreSQL metadata catalog on stats and partition values.
-- The upstream DuckLakeMetadata query-log assertions are omitted: the SPI metadata manager does not log.
CALL ducklake.set_option('data_inlining_row_limit', 0);
SET DATESTYLE TO 'ISO, YMD';
CREATE TABLE upstream_extended_file_list (id integer, ts timestamp, bucket_key text) USING ducklake;
CALL ducklake.set_partition('upstream_extended_file_list'::regclass, 'bucket(4, bucket_key)');
INSERT INTO upstream_extended_file_list VALUES
    (1, '2026-01-01', 'bucket'), (2, '2026-01-02', 'bucket'), (3, '2026-01-03', 'bucket');
INSERT INTO upstream_extended_file_list VALUES
    (4, '2026-01-04', 'other'), (5, '2026-01-05', 'other'), (6, '2026-01-06', 'other');
SELECT max(snapshot_id) AS before_delete FROM ducklake.ducklake_snapshot \gset
\set QUIET off
DELETE FROM upstream_extended_file_list WHERE id = 2;
SELECT max(snapshot_id) AS first_delete FROM ducklake.ducklake_snapshot \gset
-- Reuse the existing partial delete file while pruning on timestamp stats and bucket partition values.
DELETE FROM upstream_extended_file_list
WHERE ts >= TIMESTAMP '2026-01-02' AND ts < TIMESTAMP '2026-01-04' AND bucket_key = 'bucket';
SELECT count(*), sum(id) FROM upstream_extended_file_list;
SELECT count(*), sum(r['id']::integer)
FROM ducklake.time_travel('upstream_extended_file_list'::regclass, :before_delete) AS r;
SELECT count(*), sum(r['id']::integer)
FROM ducklake.time_travel('upstream_extended_file_list'::regclass, :first_delete) AS r;
-- Rewriting a delete file must preserve the snapshot of each earlier deletion.
SELECT r['id']::integer AS id, r['snapshot_id']::bigint = :first_delete AS deleted_first
FROM ducklake.table_deletions('upstream_extended_file_list'::regclass, :first_delete, :first_delete + 1) AS r
ORDER BY id;
-- An added column has no stats in old files; newly written all-NULL columns have NULL min/max stats.
ALTER TABLE upstream_extended_file_list ADD COLUMN score integer;
DELETE FROM upstream_extended_file_list WHERE score IS NULL AND id = 4;
INSERT INTO upstream_extended_file_list VALUES (8, '2026-01-08', 'other', NULL);
DELETE FROM upstream_extended_file_list WHERE score IS NULL AND id = 8;
SELECT count(*), sum(id) FROM upstream_extended_file_list;

-- Unsafe PostgreSQL temporal stats casts must not prune a matching file or fail the delete.
CREATE TABLE upstream_extended_file_list_temporal (ts timestamp) USING ducklake;
INSERT INTO upstream_extended_file_list_temporal VALUES
    (TIMESTAMP '0002-01-01 BC'), (TIMESTAMP '2026-01-01'), (TIMESTAMP '10000-01-01');
SELECT ts FROM upstream_extended_file_list_temporal
WHERE ts >= TIMESTAMP '2026-01-01' AND ts < TIMESTAMP '2027-01-01' ORDER BY ts DESC LIMIT 1;
DELETE FROM upstream_extended_file_list_temporal WHERE ts >= TIMESTAMP '2026-01-01' AND ts < TIMESTAMP '2027-01-01';
-- An unsupported pruning constant is left for the final data filter.
DELETE FROM upstream_extended_file_list_temporal WHERE ts = TIMESTAMP '10000-01-01';
SELECT ts = TIMESTAMP '0002-01-01 BC' AS only_bc_row_left FROM upstream_extended_file_list_temporal;
\set QUIET on
DROP TABLE upstream_extended_file_list;
DROP TABLE upstream_extended_file_list_temporal;
RESET DATESTYLE;
