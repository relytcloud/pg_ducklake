# Upstream: test/sql/stats/table_stats_null_totals_retry.test
# A commit that follows a concurrent commit reads a table stats row without totals.
setup {
  DROP TABLE IF EXISTS upstream_iso_null_totals_t, upstream_iso_null_totals_u;
  CREATE TABLE upstream_iso_null_totals_t (i integer) USING ducklake;
  CREATE TABLE upstream_iso_null_totals_u (i integer) USING ducklake;
}
setup { CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_iso_null_totals_t'::regclass); }
setup { CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_iso_null_totals_u'::regclass); }
setup { INSERT INTO upstream_iso_null_totals_t VALUES (10), (11); }

session s1
step s1_begin  { BEGIN; }
step s1_insert { INSERT INTO upstream_iso_null_totals_t VALUES (20); }
step s1_commit { COMMIT; }

session s2
# The commit of s1 collides with this one.
step s2_insert { INSERT INTO upstream_iso_null_totals_u VALUES (1); }
step s2_clear_totals {
  UPDATE ducklake.ducklake_table_stats SET record_count = NULL, file_size_bytes = NULL
   WHERE table_id = (SELECT table_id FROM ducklake.ducklake_table
                      WHERE table_name = 'upstream_iso_null_totals_t' AND end_snapshot IS NULL);
}
step s2_check_rows {
  SELECT count(DISTINCT ducklake.rowid()) AS distinct_row_ids, count(*) AS rows
    FROM upstream_iso_null_totals_t;
}
step s2_check_stats {
  SELECT count(*) AS stat_rows, max(s.record_count) AS record_count, max(s.next_row_id) AS next_row_id,
         max(s.file_size_bytes) = (SELECT sum(d.file_size_bytes) FROM ducklake.ducklake_data_file d
                                    WHERE d.end_snapshot IS NULL AND d.table_id = t.table_id) AS size_matches
    FROM ducklake.ducklake_table_stats s
    JOIN ducklake.ducklake_table t USING (table_id)
   WHERE t.table_name = 'upstream_iso_null_totals_t' AND t.end_snapshot IS NULL
   GROUP BY t.table_id;
}

teardown { DROP TABLE IF EXISTS upstream_iso_null_totals_t, upstream_iso_null_totals_u; }

permutation s1_begin s1_insert s2_insert s2_clear_totals s1_commit s2_check_rows s2_check_stats
