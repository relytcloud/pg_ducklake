# Upstream: test/sql/retry/dropped_file_commit_retry.test
# A delete that drops a whole data file updates the table stats when its commit is retried.
setup { DROP TABLE IF EXISTS upstream_iso_dropped_retry, upstream_iso_dropped_retry_other; }
setup { CALL ducklake.set_option('data_inlining_row_limit', 0); }
setup { CREATE TABLE upstream_iso_dropped_retry (i integer) USING ducklake; }
setup { INSERT INTO upstream_iso_dropped_retry SELECT i FROM generate_series(0, 99) AS g(i); }
setup { INSERT INTO upstream_iso_dropped_retry SELECT i FROM generate_series(100, 199) AS g(i); }
setup { CREATE TABLE upstream_iso_dropped_retry_other (i integer) USING ducklake; }

session s1
step s1_begin { BEGIN; }
step s1_delete { DELETE FROM upstream_iso_dropped_retry WHERE i < 100; }
step s1_commit { COMMIT; }

session s2
step s2_insert { INSERT INTO upstream_iso_dropped_retry_other VALUES (1); }

session checker
step check { SELECT count(*), min(i), max(i) FROM upstream_iso_dropped_retry; }
step check_files { SELECT count(*) AS data_files FROM ducklake.list_files('upstream_iso_dropped_retry'::regclass); }
step check_stats {
  SELECT s.record_count FROM ducklake.ducklake_table_stats s
  JOIN ducklake.ducklake_table t ON t.table_id = s.table_id AND t.end_snapshot IS NULL
  WHERE t.table_name = 'upstream_iso_dropped_retry';
}
teardown { DROP TABLE IF EXISTS upstream_iso_dropped_retry, upstream_iso_dropped_retry_other; }

permutation s1_begin s1_delete s2_insert s1_commit check check_files check_stats
