# Upstream: test/sql/transaction/transaction_conflicts_replaced_delete_file.test
# Concurrent deletes that replace the same delete file conflict.
# Every losing transaction uses its own session.
setup { DROP TABLE IF EXISTS upstream_iso_replaced_del; }
setup { CALL ducklake.set_option('data_inlining_row_limit', 0); }
setup { CREATE TABLE upstream_iso_replaced_del USING ducklake AS SELECT i FROM generate_series(0, 999) AS g(i); }
setup { DELETE FROM upstream_iso_replaced_del WHERE i = 0; }

session prep
step prep_inline { CALL ducklake.set_option('data_inlining_row_limit', 1); }
step prep_delete_3 { DELETE FROM upstream_iso_replaced_del WHERE i = 3; }
step prep_second_file { INSERT INTO upstream_iso_replaced_del SELECT i FROM generate_series(1000, 1999) AS g(i); }
step prep_delete_1000 { DELETE FROM upstream_iso_replaced_del WHERE i = 1000; }

session w
step w_begin { BEGIN; }
step w_delete_1 { DELETE FROM upstream_iso_replaced_del WHERE i = 1; }
step w_delete_5_6 { DELETE FROM upstream_iso_replaced_del WHERE i IN (5, 6); }
step w_delete_7 { DELETE FROM upstream_iso_replaced_del WHERE i = 7; }
step w_flush { SELECT count(*) AS flushed FROM ducklake.flush_inlined_data('upstream_iso_replaced_del'::regclass); }
step w_commit { COMMIT; }

session a
setup { SELECT count(*) FROM upstream_iso_replaced_del; }
step a_begin { BEGIN; }
step a_delete_2 { DELETE FROM upstream_iso_replaced_del WHERE i = 2; }
step a_commit { COMMIT; }
step a_rollback { ROLLBACK; }

session b
setup { SELECT count(*) FROM upstream_iso_replaced_del; }
step b_begin { BEGIN; }
step b_delete_4_5 { DELETE FROM upstream_iso_replaced_del WHERE i IN (4, 5); }
step b_commit { COMMIT; }
step b_rollback { ROLLBACK; }

session c
setup { SELECT count(*) FROM upstream_iso_replaced_del; }
step c_begin { BEGIN; }
step c_flush { SELECT count(*) AS flushed FROM ducklake.flush_inlined_data('upstream_iso_replaced_del'::regclass); }
step c_commit { COMMIT; }
step c_rollback { ROLLBACK; }

session d
step d_begin { BEGIN; }
step d_delete_1001 { DELETE FROM upstream_iso_replaced_del WHERE i = 1001; }
step d_commit { COMMIT; }

session checker
step check_rows { SELECT array_agg(i ORDER BY i) AS below_8 FROM upstream_iso_replaced_del WHERE i < 8; }
step check_count { SELECT count(*), count(DISTINCT i), count(*) FILTER (WHERE i IN (7, 1000, 1001)) AS deleted_left FROM upstream_iso_replaced_del; }
step check_delete_files {
  SELECT count(*) AS delete_files FROM ducklake.ducklake_delete_file d
  JOIN ducklake.ducklake_table t ON t.table_id = d.table_id AND t.end_snapshot IS NULL
  WHERE t.table_name = 'upstream_iso_replaced_del' AND d.end_snapshot IS NULL;
}
teardown {
  DROP TABLE IF EXISTS upstream_iso_replaced_del;
  CALL ducklake.set_option('data_inlining_row_limit', 0);
}

# both deletes replace the delete file of the same data file
permutation w_begin a_begin w_delete_1 a_delete_2 w_commit a_commit a_rollback check_rows check_delete_files
# a flush of inlined deletes also replaces the delete file
permutation prep_inline prep_delete_3 w_begin b_begin w_flush b_delete_4_5 w_commit b_commit b_rollback check_rows check_delete_files
permutation prep_inline prep_delete_3 w_begin c_begin w_delete_5_6 c_flush w_commit c_commit c_rollback check_rows check_delete_files
# deletes that replace the delete files of different data files do not conflict
permutation prep_second_file prep_delete_1000 w_begin d_begin w_delete_7 d_delete_1001 w_commit d_commit check_count check_delete_files
