-- Upstream: test/sql/transaction/expire_cleanup_same_transaction.test
-- The files of snapshots expired in a transaction can be cleaned up in the same transaction.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_expire_cleanup_txn USING ducklake AS SELECT g AS i FROM generate_series(0, 9) AS g;
DELETE FROM upstream_expire_cleanup_txn;

PREPARE upstream_expire_cleanup_old AS
SELECT count(*) AS old_files
FROM ducklake.query($$SELECT * FROM ducklake_cleanup_old_files('pgducklake', cleanup_all => true, dry_run => true)$$) r
WHERE r['path']::text LIKE '%/upstream_expire_cleanup_txn/%';
EXECUTE upstream_expire_cleanup_old;
BEGIN;
SELECT count(*) > 0 AS expired
FROM ducklake.query($$SELECT * FROM ducklake_expire_snapshots('pgducklake', older_than => now())$$);
EXECUTE upstream_expire_cleanup_old;
COMMIT;
EXECUTE upstream_expire_cleanup_old;

DEALLOCATE upstream_expire_cleanup_old;
DROP TABLE upstream_expire_cleanup_txn;
