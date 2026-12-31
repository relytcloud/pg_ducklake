# Upstream: test/sql/transaction/failed_commit_conflict_releases_transaction.test
# A COMMIT that fails on a conflict releases its DuckLake transaction: after ROLLBACK the session writes again.
# The losing transaction deletes while the winner inserts, the one conflict whose message carries no catalog id.
setup
{
  DROP TABLE IF EXISTS upstream_iso_failed_commit;
  CALL ducklake.set_option('data_inlining_row_limit', 0);
  CREATE TABLE upstream_iso_failed_commit (k integer, v integer) USING ducklake;
}
setup { INSERT INTO upstream_iso_failed_commit VALUES (1, 1); }

session s1
step s1_begin  { BEGIN; }
step s1_insert { INSERT INTO upstream_iso_failed_commit VALUES (2, 2); }
step s1_commit { COMMIT; }

session s2
step s2_warm     { SELECT count(*) FROM upstream_iso_failed_commit; }
step s2_begin    { BEGIN; }
step s2_delete   { DELETE FROM upstream_iso_failed_commit WHERE k = 1; }
step s2_commit   { COMMIT; }
step s2_rollback { ROLLBACK; }
step s2_update   { UPDATE upstream_iso_failed_commit SET v = v + 10 WHERE k = 1; }

session checker
step check_rows { SELECT * FROM upstream_iso_failed_commit ORDER BY k; }

teardown { DROP TABLE IF EXISTS upstream_iso_failed_commit; }

permutation s2_warm s1_begin s1_insert s2_begin s2_delete s1_commit s2_commit s2_rollback s2_update check_rows
