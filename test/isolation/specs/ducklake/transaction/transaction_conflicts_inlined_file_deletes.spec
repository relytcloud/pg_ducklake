# Upstream: test/sql/transaction/transaction_conflicts_inlined_file_deletes.test
# An inlined delete and a delete file on the same data file conflict.
# Every losing transaction uses its own session.
setup { DROP TABLE IF EXISTS upstream_iso_inl_file_del, upstream_iso_inl_file_del2; }
setup { CALL ducklake.set_option('data_inlining_row_limit', 10); }
setup { CREATE TABLE upstream_iso_inl_file_del USING ducklake AS SELECT i AS id FROM generate_series(0, 99) AS g(i); }
setup { INSERT INTO upstream_iso_inl_file_del SELECT i FROM generate_series(100, 119) AS g(i); }
setup { CREATE TABLE upstream_iso_inl_file_del2 USING ducklake AS SELECT i AS id FROM generate_series(0, 99) AS g(i); }
setup { DELETE FROM upstream_iso_inl_file_del2 WHERE id = 10; }

session w
step w_begin { BEGIN; }
step w_delete_50 { DELETE FROM upstream_iso_inl_file_del WHERE id = 50; }
step w_delete_60_89 { DELETE FROM upstream_iso_inl_file_del WHERE id >= 60 AND id < 90; }
step w_delete_105 { DELETE FROM upstream_iso_inl_file_del WHERE id = 105; }
step w_delete_1 { DELETE FROM upstream_iso_inl_file_del WHERE id = 1; }
step w_flush { SELECT count(*) AS flushed FROM ducklake.flush_inlined_data('upstream_iso_inl_file_del2'::regclass); }
step w_commit { COMMIT; }
step w_log_on { SELECT ducklake.raw_query($$ CALL enable_logging('DuckLakeMetadata') $$); }
step w_log_check {
  SELECT * FROM ducklake.query($$
    SELECT count(*) > 0 AS logged,
           count(*) FILTER (WHERE query ILIKE '%ducklake_inlined_delete_%begin_snapshot > %') AS delete_lookups
    FROM duckdb_logs_parsed('DuckLakeMetadata') $$);
}
step w_log_off { SELECT ducklake.raw_query($$ CALL disable_logging() $$); }

session a
setup { SELECT count(*) FROM upstream_iso_inl_file_del; }
step a_begin { BEGIN; }
step a_delete_50_79 { DELETE FROM upstream_iso_inl_file_del WHERE id >= 50 AND id < 80; }
step a_commit { COMMIT; }
step a_rollback { ROLLBACK; }

session b
setup { SELECT count(*) FROM upstream_iso_inl_file_del; }
step b_begin { BEGIN; }
step b_delete_70 { DELETE FROM upstream_iso_inl_file_del WHERE id = 70; }
step b_commit { COMMIT; }
step b_rollback { ROLLBACK; }

session c
setup { SELECT count(*) FROM upstream_iso_inl_file_del; }
step c_begin { BEGIN; }
step c_delete_100_up { DELETE FROM upstream_iso_inl_file_del WHERE id >= 100; }
step c_commit { COMMIT; }
step c_rollback { ROLLBACK; }

session d
step d_begin { BEGIN; }
step d_delete_100_up { DELETE FROM upstream_iso_inl_file_del WHERE id >= 100; }
step d_delete_20 { DELETE FROM upstream_iso_inl_file_del2 WHERE id = 20; }
step d_commit { COMMIT; }

session checker
step check_50_79 { SELECT count(*), count(DISTINCT id), count(*) FILTER (WHERE id >= 50 AND id < 80) AS in_range FROM upstream_iso_inl_file_del; }
step check_60_89 { SELECT count(*), count(DISTINCT id), count(*) FILTER (WHERE id >= 60 AND id < 90) AS in_range FROM upstream_iso_inl_file_del; }
step check_100_up { SELECT count(*), count(*) FILTER (WHERE id >= 100) AS in_range FROM upstream_iso_inl_file_del; }
step check_1_100_up { SELECT count(*), count(*) FILTER (WHERE id >= 100 OR id = 1) AS in_range FROM upstream_iso_inl_file_del; }
step check_flush { SELECT count(*), count(*) FILTER (WHERE id = 10) AS id_10, count(*) FILTER (WHERE id = 20) AS id_20 FROM upstream_iso_inl_file_del2; }
step check_flush_files {
  SELECT count(*) AS delete_files FROM ducklake.ducklake_delete_file d
  JOIN ducklake.ducklake_table t ON t.table_id = d.table_id AND t.end_snapshot IS NULL
  WHERE t.table_name = 'upstream_iso_inl_file_del2' AND d.end_snapshot IS NULL;
}
teardown {
  DROP TABLE IF EXISTS upstream_iso_inl_file_del, upstream_iso_inl_file_del2;
  CALL ducklake.set_option('data_inlining_row_limit', 0);
}

# one row is an inlined delete, thirty rows go to a delete file
permutation w_begin a_begin w_delete_50 a_delete_50_79 w_commit a_commit a_rollback check_50_79
# the delete file commits first
permutation w_begin b_begin w_delete_60_89 b_delete_70 w_commit b_commit b_rollback check_60_89
# a delete that drops the whole data file also conflicts with an inlined delete
permutation w_begin c_begin w_delete_105 c_delete_100_up w_commit c_commit c_rollback check_100_up
# deletes on different data files do not conflict
permutation w_begin d_begin w_delete_1 d_delete_100_up w_commit d_commit check_1_100_up
# flushing the inlined deletes of a data file does not conflict with a later inlined delete of that file
# the retrying flush looks up no inlined delete
permutation w_log_on w_begin d_begin w_flush d_delete_20 check_flush_files d_commit w_commit w_log_check w_log_off check_flush check_flush_files
