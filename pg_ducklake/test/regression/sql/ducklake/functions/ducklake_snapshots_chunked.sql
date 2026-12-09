-- Upstream: test/sql/functions/ducklake_snapshots_chunked.test
-- Snapshot maps and commit metadata are preserved across output chunks.
CREATE TABLE upstream_snapshots_chunked (i integer) USING ducklake;
SELECT max(snapshot_id) AS base FROM ducklake.ducklake_snapshot \gset

-- Populate enough history to span several output chunks; the rollback removes it again.
BEGIN;
INSERT INTO ducklake.ducklake_snapshot
SELECT :base + i, to_timestamp(4102444800 + i), s.schema_version, s.next_catalog_id, s.next_file_id
FROM generate_series(1, 4097) AS i, ducklake.ducklake_snapshot s
WHERE s.snapshot_id = :base;
INSERT INTO ducklake.ducklake_snapshot_changes
SELECT :base + i,
       CASE WHEN i % 2 = 1 THEN 'inserted_into_table:' || i || ',deleted_from_table:' || (i + 1) END,
       CASE WHEN i % 2 = 1 THEN 'author ' || i END,
       CASE WHEN i % 2 = 1 THEN 'message ' || i END,
       CASE WHEN i % 2 = 1 THEN 'extra ' || i END
FROM generate_series(1, 4097) AS i;

SELECT count(*), count(DISTINCT n), min(n), max(n)
FROM (SELECT r['snapshot_id']::bigint - :base AS n FROM ducklake.snapshots() r) s
WHERE n > 0;

SELECT count(*) AS mismatches
FROM (SELECT r['snapshot_id']::bigint - :base AS n,
             r['snapshot_time']::timestamptz AS snapshot_time,
             r['changes']::text AS changes,
             r['author']::text AS author,
             r['commit_message']::text AS commit_message,
             r['commit_extra_info']::text AS commit_extra_info
      FROM ducklake.snapshots() r) s
WHERE n > 0 AND (
    snapshot_time IS DISTINCT FROM to_timestamp(4102444800 + n) OR
    changes IS DISTINCT FROM CASE WHEN n % 2 = 1
        THEN '{tables_inserted_into=[' || n || '], tables_deleted_from=[' || (n + 1) || ']}'
        ELSE '{}' END OR
    author IS DISTINCT FROM CASE WHEN n % 2 = 1 THEN 'author ' || n END OR
    commit_message IS DISTINCT FROM CASE WHEN n % 2 = 1 THEN 'message ' || n END OR
    commit_extra_info IS DISTINCT FROM CASE WHEN n % 2 = 1 THEN 'extra ' || n END
);

SELECT r['changes'] AS changes, r['commit_message'] AS commit_message
FROM ducklake.snapshots() r WHERE r['snapshot_id']::bigint = :base + 4097;

SELECT format('SELECT author, commit_message, commit_extra_info FROM ducklake_expire_snapshots(''pgducklake'', dry_run => true, versions => [%s])',
              :base + 4095) AS expire_query \gset
SELECT * FROM ducklake.query(:'expire_query');

UPDATE ducklake.ducklake_snapshot_changes SET changes_made = 'unknown:1' WHERE snapshot_id = :base + 4097;
SELECT count(*) AS still_counted
FROM ducklake.snapshots() r WHERE r['snapshot_id']::bigint > :base;
\set VERBOSITY sqlstate
SELECT r['changes'] FROM ducklake.snapshots() r WHERE r['snapshot_id']::bigint = :base + 4097;
\set VERBOSITY default
ROLLBACK;
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;

SELECT count(*) AS leftover FROM ducklake.ducklake_snapshot WHERE snapshot_id > :base;
DROP TABLE upstream_snapshots_chunked;
