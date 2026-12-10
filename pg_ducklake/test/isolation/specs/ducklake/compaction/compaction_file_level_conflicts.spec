# Upstream: test/sql/compaction/compaction_file_level_conflicts.test
# Compactions do not conflict with concurrent deletes and compactions that touch other files.
# Skip: the two cases that do conflict; their error text carries catalog file ids that depend on the
# schedule. compaction_delete_conflict covers the compaction-first conflict.
setup {
  DROP TABLE IF EXISTS upstream_iso_cflc_t, upstream_iso_cflc_f;
  CALL ducklake.set_option('data_inlining_row_limit', 0);
  CREATE TABLE upstream_iso_cflc_t (i integer, s text) USING ducklake;
  CREATE TABLE upstream_iso_cflc_f (i integer) USING ducklake;
}
# two small files and one big file, the merges below only take the small files
setup { INSERT INTO upstream_iso_cflc_t SELECT g, 'x' FROM generate_series(0, 4) AS g; }
setup { INSERT INTO upstream_iso_cflc_t SELECT g, 'y' FROM generate_series(0, 4) AS g; }
setup { INSERT INTO upstream_iso_cflc_t SELECT g, 'b' FROM generate_series(0, 19999) AS g; }
setup { INSERT INTO upstream_iso_cflc_f SELECT 100 + g FROM generate_series(0, 99) AS g; }
setup { INSERT INTO upstream_iso_cflc_f SELECT g FROM generate_series(0, 99) AS g; }
setup { DELETE FROM upstream_iso_cflc_f WHERE i = 105; }

session s1
step s1_begin { BEGIN; }
step s1_merge_small {
  SELECT * FROM ducklake.query($$
    SELECT files_processed, files_created
    FROM ducklake_merge_adjacent_files('pgducklake', 'upstream_iso_cflc_t', schema => 'public', max_file_size => 10000)
  $$);
}
step s1_rewrite {
  SELECT * FROM ducklake.query($$
    SELECT files_processed
    FROM ducklake_rewrite_data_files('pgducklake', 'upstream_iso_cflc_f', schema => 'public', delete_threshold => 0)
  $$);
}
step s1_commit { COMMIT; }

session s2
step s2_add_big { INSERT INTO upstream_iso_cflc_t SELECT g, 'c' FROM generate_series(0, 19999) AS g; }
step s2_begin { BEGIN; }
step s2_delete_big { DELETE FROM upstream_iso_cflc_t WHERE s = 'b' AND i < 100; }
step s2_merge_big {
  SELECT * FROM ducklake.query($$
    SELECT files_processed, files_created
    FROM ducklake_merge_adjacent_files('pgducklake', 'upstream_iso_cflc_t', schema => 'public', min_file_size => 10000, max_file_size => 10000000)
  $$);
}
step s2_delete_file { DELETE FROM upstream_iso_cflc_f WHERE i < 100; }
step s2_insert { INSERT INTO upstream_iso_cflc_f SELECT 1000000 FROM generate_series(1, 20); }
step s2_commit { COMMIT; }

session checker
step check_t {
  SELECT count(*), count(*) FILTER (WHERE s = 'b') AS big_rows, count(DISTINCT s) AS sources,
         (SELECT count(*) FROM ducklake.list_files('upstream_iso_cflc_t'::regclass)) AS files
  FROM upstream_iso_cflc_t;
}
step check_f {
  SELECT count(*), min(i), max(i), count(*) FILTER (WHERE i = 1000000) AS inserted FROM upstream_iso_cflc_f;
}
step check_f_stats {
  SELECT s.record_count FROM ducklake.ducklake_table_stats s JOIN ducklake.ducklake_table t USING (table_id)
  WHERE t.table_name = 'upstream_iso_cflc_f' AND t.end_snapshot IS NULL;
}

teardown { DROP TABLE IF EXISTS upstream_iso_cflc_t, upstream_iso_cflc_f; }

# a merge and a delete of another file both commit, the merge first
permutation s1_begin s2_begin s1_merge_small s2_delete_big s1_commit s2_commit check_t
# the delete first
permutation s1_begin s2_begin s1_merge_small s2_delete_big s2_commit s1_commit check_t
# two merges of disjoint files both commit
permutation s2_add_big s1_begin s2_begin s1_merge_small s2_merge_big s1_commit s2_commit check_t
# a rewrite keeps the table stats of a delete that commits first
permutation s1_begin s2_begin s1_rewrite s2_delete_file s2_commit s1_commit check_f check_f_stats
# and the table stats of an insert that commits first
permutation s1_begin s2_begin s1_rewrite s2_insert s2_commit s1_commit check_f
