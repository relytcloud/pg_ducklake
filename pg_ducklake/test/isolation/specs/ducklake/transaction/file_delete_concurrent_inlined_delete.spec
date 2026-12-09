# Upstream: test/sql/transaction/file_delete_concurrent_inlined_delete.test
# A delete file on a data file commits after a concurrent delete of inlined rows of the same table.
setup
{
  DROP TABLE IF EXISTS upstream_iso_file_inlined_delete;
  CALL ducklake.set_option('data_inlining_row_limit', 10);
  CREATE TABLE upstream_iso_file_inlined_delete (i integer) USING ducklake;
}
setup { INSERT INTO upstream_iso_file_inlined_delete SELECT g FROM generate_series(0, 99) AS g; }
setup { INSERT INTO upstream_iso_file_inlined_delete VALUES (1000), (1001), (1002); }

session s1
step s1_begin  { BEGIN; }
step s1_delete { DELETE FROM upstream_iso_file_inlined_delete WHERE i < 50; }
step s1_commit { COMMIT; }

session s2
step s2_delete { DELETE FROM upstream_iso_file_inlined_delete WHERE i = 1000; }

session checker
step check_layout {
  SELECT (SELECT count(*) FROM ducklake.list_files('upstream_iso_file_inlined_delete'::regclass)) AS data_files,
         (SELECT count(*) FROM ducklake.ducklake_inlined_data_tables it
          JOIN ducklake.ducklake_table t USING (table_id)
          WHERE t.table_name = 'upstream_iso_file_inlined_delete' AND t.end_snapshot IS NULL) AS inlined_tables;
}
step check_rows { SELECT count(*), sum(i) FROM upstream_iso_file_inlined_delete; }
step check_delete_files {
  SELECT count(*) AS delete_files FROM ducklake.ducklake_delete_file d
  JOIN ducklake.ducklake_table t USING (table_id)
  WHERE t.table_name = 'upstream_iso_file_inlined_delete' AND t.end_snapshot IS NULL AND d.end_snapshot IS NULL;
}

teardown
{
  DROP TABLE IF EXISTS upstream_iso_file_inlined_delete;
  CALL ducklake.set_option('data_inlining_row_limit', 0);
}

permutation check_layout s1_begin s1_delete s2_delete s1_commit check_rows check_delete_files
