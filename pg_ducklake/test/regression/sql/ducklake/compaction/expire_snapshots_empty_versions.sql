-- Upstream: test/sql/compaction/expire_snapshots_empty_versions.test
-- Expiring an empty list of snapshot versions is a no-op.
CREATE TABLE upstream_esev_test (i integer) USING ducklake;
SELECT max(snapshot_id) AS created FROM ducklake.ducklake_snapshot \gset
INSERT INTO upstream_esev_test VALUES (42);
SELECT * FROM ducklake.query($$ SELECT count(*) FROM ducklake_expire_snapshots('pgducklake', versions => [], dry_run => true) $$);
SELECT * FROM ducklake.query($$ SELECT count(*) FROM ducklake_expire_snapshots('pgducklake', versions => NULL, dry_run => true) $$);
SELECT * FROM ducklake.query($$ SELECT count(*) FROM ducklake_expire_snapshots('pgducklake', versions => [NULL], dry_run => true) $$);
-- the latest snapshot cannot be expired, the one before it can
SELECT format('SELECT count(*) FROM ducklake_expire_snapshots(''pgducklake'', versions => [%s, NULL, %s], dry_run => true)',
              :created, :created + 1) AS q \gset
SELECT * FROM ducklake.query(:'q');
SELECT count(*) FROM ducklake.ducklake_snapshot WHERE snapshot_id IN (:created, :created + 1);
SELECT count(*) FROM upstream_esev_test;
DROP TABLE upstream_esev_test;
