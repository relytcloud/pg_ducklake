# Upstream: test/sql/concurrent/concurrent_upsert_absent_key.test
# A delete matching no rows must still conflict with a concurrent insert of the same key.
setup { DROP TABLE IF EXISTS upstream_iso_upsert_absent; }
setup { CREATE TABLE upstream_iso_upsert_absent (key integer, writer integer) USING ducklake; }
setup { CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_iso_upsert_absent'::regclass); }

session s1
step s1_begin { BEGIN; }
step s1_delete { DELETE FROM upstream_iso_upsert_absent WHERE key = 42; }
step s1_insert { INSERT INTO upstream_iso_upsert_absent VALUES (42, 1); }
step s1_commit { COMMIT; }

session s2
step s2_begin { BEGIN; }
step s2_delete { DELETE FROM upstream_iso_upsert_absent WHERE key = 42; }
step s2_insert { INSERT INTO upstream_iso_upsert_absent VALUES (42, 2); }
step s2_commit { COMMIT; }
step s2_rollback { ROLLBACK; }

session checker
step check { SELECT count(*) FROM upstream_iso_upsert_absent WHERE key = 42; }
teardown {
  DROP TABLE IF EXISTS upstream_iso_upsert_absent;
  DELETE FROM ducklake.ducklake_metadata WHERE key = 'data_inlining_row_limit' AND scope = 'table';
}

permutation s1_begin s2_begin s1_delete s1_insert s2_delete s2_insert s1_commit s2_commit s2_rollback check
