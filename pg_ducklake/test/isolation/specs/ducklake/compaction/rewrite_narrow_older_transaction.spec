# Upstream: test/sql/compaction/rewrite_narrow_older_transaction.test
# A zero-output rewrite narrows bounds that an older transaction still needs.
setup {
  DROP TABLE IF EXISTS upstream_iso_rnot_t;
  CREATE TABLE upstream_iso_rnot_t (i integer) USING ducklake;
}
setup { CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_iso_rnot_t'::regclass); }
setup { INSERT INTO upstream_iso_rnot_t SELECT g FROM generate_series(0, 99) AS g; }
setup { INSERT INTO upstream_iso_rnot_t SELECT g FROM generate_series(1000, 1049) AS g; }

session older
step older_begin { BEGIN ISOLATION LEVEL REPEATABLE READ; }
step older_pin { SELECT count(*) FROM upstream_iso_rnot_t; }
step older_count { SELECT count(*) FROM upstream_iso_rnot_t; }
step older_high { SELECT count(*) FROM upstream_iso_rnot_t WHERE i >= 1000; }
step older_commit { COMMIT; }

session newer
step newer_delete_1 { DELETE FROM upstream_iso_rnot_t WHERE i >= 1000 AND i < 1010; }
step newer_delete_2 { DELETE FROM upstream_iso_rnot_t WHERE i >= 1010 AND i < 1020; }
step newer_delete_3 { DELETE FROM upstream_iso_rnot_t WHERE i >= 1020 AND i < 1030; }
step newer_delete_4 { DELETE FROM upstream_iso_rnot_t WHERE i >= 1030 AND i < 1040; }
step newer_delete_5 { DELETE FROM upstream_iso_rnot_t WHERE i >= 1040 AND i < 1050; }
step newer_files {
  SELECT count(*), count(*) FILTER (WHERE f.end_snapshot IS NULL) AS live
  FROM ducklake.ducklake_data_file f JOIN ducklake.ducklake_table t USING (table_id)
  WHERE t.table_name = 'upstream_iso_rnot_t';
}
step newer_rewrite {
  SELECT * FROM ducklake.query($$
    SELECT count(*) AS rewritten_tables, sum(files_created) AS files_created
    FROM ducklake_rewrite_data_files('pgducklake', 'upstream_iso_rnot_t', schema => 'public', delete_threshold => 0)
  $$);
}
step newer_stats {
  SELECT c.min_value, c.max_value
  FROM ducklake.ducklake_table_column_stats c JOIN ducklake.ducklake_table t USING (table_id)
  WHERE t.table_name = 'upstream_iso_rnot_t' AND t.end_snapshot IS NULL;
}
step newer_high { SELECT count(*) FROM upstream_iso_rnot_t WHERE i >= 1000; }

teardown { DROP TABLE IF EXISTS upstream_iso_rnot_t; }

permutation older_begin older_pin newer_delete_1 newer_delete_2 newer_delete_3 newer_delete_4 newer_delete_5 newer_files newer_rewrite newer_stats newer_high older_count older_high older_commit
