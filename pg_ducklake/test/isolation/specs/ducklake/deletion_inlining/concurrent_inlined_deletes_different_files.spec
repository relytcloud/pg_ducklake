# Upstream: test/sql/deletion_inlining/concurrent_inlined_deletes_different_files.test
# Concurrent inlined deletes conflict only when they delete from the same data file or inlined rows.
# Every losing transaction uses its own session.
setup { DROP TABLE IF EXISTS upstream_iso_inl_del_files; }
setup { CALL ducklake.set_option('data_inlining_row_limit', 10); }
setup { CREATE TABLE upstream_iso_inl_del_files USING ducklake AS SELECT i FROM generate_series(0, 99) AS g(i); }
setup { INSERT INTO upstream_iso_inl_del_files SELECT i FROM generate_series(100, 199) AS g(i); }
setup { INSERT INTO upstream_iso_inl_del_files VALUES (1000), (1001); }

session w
step w_begin { BEGIN; }
step w_delete_5 { DELETE FROM upstream_iso_inl_del_files WHERE i = 5; }
step w_delete_1000 { DELETE FROM upstream_iso_inl_del_files WHERE i = 1000; }
step w_commit { COMMIT; }

session a
step a_begin { BEGIN; }
step a_delete_150 { DELETE FROM upstream_iso_inl_del_files WHERE i = 150; }
step a_commit { COMMIT; }

session b
step b_begin { BEGIN; }
step b_delete_7 { DELETE FROM upstream_iso_inl_del_files WHERE i = 7; }
step b_commit { COMMIT; }
step b_rollback { ROLLBACK; }

session c
step c_begin { BEGIN; }
step c_delete_1001 { DELETE FROM upstream_iso_inl_del_files WHERE i = 1001; }
step c_commit { COMMIT; }
step c_rollback { ROLLBACK; }

session checker
step check_files { SELECT count(*) AS data_files FROM ducklake.list_files('upstream_iso_inl_del_files'::regclass); }
step check { SELECT count(*), sum(i) FROM upstream_iso_inl_del_files; }
teardown {
  DROP TABLE IF EXISTS upstream_iso_inl_del_files;
  CALL ducklake.set_option('data_inlining_row_limit', 0);
}

permutation check_files w_begin a_begin w_delete_5 a_delete_150 w_commit a_commit check
permutation w_begin b_begin w_delete_5 b_delete_7 w_commit b_commit b_rollback check
permutation w_begin c_begin w_delete_1000 c_delete_1001 w_commit c_commit c_rollback check
