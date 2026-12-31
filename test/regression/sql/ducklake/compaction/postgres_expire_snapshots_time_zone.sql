-- Upstream: test/sql/compaction/postgres_expire_snapshots_time_zone.test
-- Snapshot time filters on a Postgres catalog whose session time zone is not UTC.
SET timezone = 'America/New_York';
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_pestz_t (i integer) USING ducklake;
INSERT INTO upstream_pestz_t VALUES (1);
SELECT snapshot_time AS first_insert FROM ducklake.ducklake_snapshot ORDER BY snapshot_id DESC LIMIT 1 \gset
INSERT INTO upstream_pestz_t VALUES (2);
SELECT r['i'] AS i FROM ducklake.time_travel('upstream_pestz_t', :'first_insert'::timestamptz) AS r;
SELECT count(*) AS snapshots FROM ducklake.ducklake_snapshot \gset
SELECT * FROM ducklake.query($$
    SELECT count(*) FROM ducklake_expire_snapshots('pgducklake', dry_run => true, older_than => now() - INTERVAL 1 HOUR)
$$);
SELECT * FROM ducklake.query($$
    SELECT count(*) FROM ducklake_expire_snapshots('pgducklake', older_than => now() - INTERVAL 1 HOUR)
$$);
SELECT count(*) = :snapshots AS nothing_expired FROM ducklake.ducklake_snapshot;
SELECT i FROM upstream_pestz_t ORDER BY i;
DROP TABLE upstream_pestz_t;
RESET timezone;
