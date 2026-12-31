# Upstream: test/sql/deletion_inlining/test_deletion_inlining_table_visibility.test
# A transaction older than the inlined deletion table reads its own snapshot.
setup { DROP TABLE IF EXISTS upstream_iso_del_visibility; }
setup { CALL ducklake.set_option('data_inlining_row_limit', 10); }
setup { CREATE TABLE upstream_iso_del_visibility USING ducklake AS SELECT a FROM generate_series(0, 49) AS g(a); }

session s1
step s1_delete { DELETE FROM upstream_iso_del_visibility WHERE a < 5; }
step s1_read { SELECT count(*), sum(a) FROM upstream_iso_del_visibility; }

session s2
step s2_begin { BEGIN ISOLATION LEVEL REPEATABLE READ; }
step s2_read { SELECT count(*), sum(a) FROM upstream_iso_del_visibility; }
step s2_commit { COMMIT; }
step s2_delete { DELETE FROM upstream_iso_del_visibility WHERE a >= 5 AND a < 10; }
teardown {
  DROP TABLE IF EXISTS upstream_iso_del_visibility;
  CALL ducklake.set_option('data_inlining_row_limit', 0);
}

permutation s2_begin s2_read s1_delete s1_read s2_read s2_commit s2_read s2_delete s1_read
