# Upstream: test/sql/concurrent/concurrent_merge_into_insert_only.test
# An insert-only MERGE conflicts with concurrent inserts into its table.
# Every losing transaction uses its own session.
setup { DROP TABLE IF EXISTS upstream_iso_merge_io, upstream_iso_merge_io_inl; }
setup { CREATE TABLE upstream_iso_merge_io (key integer, writer integer) USING ducklake; }
setup { CREATE TABLE upstream_iso_merge_io_inl (key integer, writer integer) USING ducklake; }
setup { CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_iso_merge_io'::regclass); }
setup { CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_iso_merge_io_inl'::regclass); }

session w
step w_begin { BEGIN; }
step w_merge { MERGE INTO upstream_iso_merge_io AS t USING (SELECT 42 AS key, 1 AS writer) AS s ON t.key = s.key
  WHEN NOT MATCHED THEN INSERT VALUES (s.key, s.writer); }
step w_insert { INSERT INTO upstream_iso_merge_io VALUES (42, 1); }
step w_merge_delete { MERGE INTO upstream_iso_merge_io AS t USING (SELECT 42 AS key, 1 AS writer) AS s ON t.key = s.key
  WHEN MATCHED THEN DELETE
  WHEN NOT MATCHED THEN INSERT VALUES (s.key, s.writer); }
step w_merge_inl { MERGE INTO upstream_iso_merge_io_inl AS t USING (SELECT 42 AS key, 1 AS writer) AS s ON t.key = s.key
  WHEN NOT MATCHED THEN INSERT VALUES (s.key, s.writer); }
step w_insert_inl { INSERT INTO upstream_iso_merge_io_inl VALUES (42, 1); }
step w_merge_delete_inl { MERGE INTO upstream_iso_merge_io_inl AS t USING (SELECT 42 AS key, 1 AS writer) AS s ON t.key = s.key
  WHEN MATCHED THEN DELETE
  WHEN NOT MATCHED THEN INSERT VALUES (s.key, s.writer); }
step w_commit { COMMIT; }

session a
step a_begin { BEGIN; }
step a_merge { MERGE INTO upstream_iso_merge_io AS t USING (SELECT 42 AS key, 2 AS writer) AS s ON t.key = s.key
  WHEN NOT MATCHED THEN INSERT VALUES (s.key, s.writer); }
step a_commit { COMMIT; }
step a_rollback { ROLLBACK; }

session b
step b_begin { BEGIN; }
step b_merge { MERGE INTO upstream_iso_merge_io AS t USING (SELECT 42 AS key, 2 AS writer) AS s ON t.key = s.key
  WHEN NOT MATCHED THEN INSERT VALUES (s.key, s.writer); }
step b_commit { COMMIT; }
step b_rollback { ROLLBACK; }

session c
step c_begin { BEGIN; }
step c_merge { MERGE INTO upstream_iso_merge_io AS t USING (SELECT 42 AS key, 2 AS writer) AS s ON t.key = s.key
  WHEN MATCHED THEN DELETE
  WHEN NOT MATCHED THEN INSERT VALUES (s.key, s.writer); }
step c_commit { COMMIT; }
step c_rollback { ROLLBACK; }

session d
step d_begin { BEGIN; }
step d_merge { MERGE INTO upstream_iso_merge_io_inl AS t USING (SELECT 42 AS key, 2 AS writer) AS s ON t.key = s.key
  WHEN NOT MATCHED THEN INSERT VALUES (s.key, s.writer); }
step d_commit { COMMIT; }
step d_rollback { ROLLBACK; }

session e
step e_begin { BEGIN; }
step e_merge { MERGE INTO upstream_iso_merge_io_inl AS t USING (SELECT 42 AS key, 2 AS writer) AS s ON t.key = s.key
  WHEN NOT MATCHED THEN INSERT VALUES (s.key, s.writer); }
step e_commit { COMMIT; }
step e_rollback { ROLLBACK; }

session f
step f_begin { BEGIN; }
step f_merge { MERGE INTO upstream_iso_merge_io_inl AS t USING (SELECT 42 AS key, 2 AS writer) AS s ON t.key = s.key
  WHEN MATCHED THEN DELETE
  WHEN NOT MATCHED THEN INSERT VALUES (s.key, s.writer); }
step f_commit { COMMIT; }
step f_rollback { ROLLBACK; }

session checker
step check { SELECT key, writer FROM upstream_iso_merge_io ORDER BY key; }
step check_inl { SELECT key, writer FROM upstream_iso_merge_io_inl ORDER BY key; }
teardown {
  DROP TABLE IF EXISTS upstream_iso_merge_io, upstream_iso_merge_io_inl;
  DELETE FROM ducklake.ducklake_metadata WHERE key = 'data_inlining_row_limit' AND scope = 'table';
}

permutation w_begin a_begin w_merge a_merge w_commit a_commit a_rollback check
permutation w_begin b_begin w_insert b_merge w_commit b_commit b_rollback check
permutation w_begin c_begin w_merge_delete c_merge w_commit c_commit c_rollback check
permutation w_begin d_begin w_merge_inl d_merge w_commit d_commit d_rollback check_inl
permutation w_begin e_begin w_insert_inl e_merge w_commit e_commit e_rollback check_inl
permutation w_begin f_begin w_merge_delete_inl f_merge w_commit f_commit f_rollback check_inl
