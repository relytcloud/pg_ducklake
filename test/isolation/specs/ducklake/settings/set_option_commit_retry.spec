# Upstream: test/sql/settings/set_option_commit_retry.test
# Options set in a transaction are written by its commit, also when the commit is retried.
# Skip: ALTER TABLE ... SET/RESET (option) and CREATE TABLE ... WITH (option) have no PostgreSQL spelling.
setup {
  DROP TABLE IF EXISTS upstream_iso_socr_t, upstream_iso_socr_u;
  CALL ducklake.set_option('data_inlining_row_limit', 0);
  CREATE TABLE upstream_iso_socr_t (i integer) USING ducklake;
  CREATE TABLE upstream_iso_socr_u (i integer) USING ducklake;
}

session s1
step s1_insert { INSERT INTO upstream_iso_socr_t VALUES (2); }

session s2
step s2_begin { BEGIN; }
step s2_pin { SELECT count(*) FROM upstream_iso_socr_t; }
step s2_set_compression { CALL ducklake.set_option('parquet_compression', 'gzip', 'upstream_iso_socr_u'::regclass); }
step s2_set_row_group_size { CALL ducklake.set_option('parquet_row_group_size', 1000, 'upstream_iso_socr_u'::regclass); }
step s2_set_only { CALL ducklake.set_option('parquet_compression', 'snappy', 'upstream_iso_socr_t'::regclass); }
step s2_options {
  SELECT option_name, value FROM ducklake.options()
  WHERE scope = 'TABLE' AND scope_entry LIKE 'public.upstream_iso_socr%' ORDER BY option_name, scope_entry;
}
step s2_insert { INSERT INTO upstream_iso_socr_t VALUES (1); }
step s2_commit { COMMIT; }

session checker
step check_rows { SELECT count(*) FROM upstream_iso_socr_t; }
step check_options {
  SELECT option_name, value, scope_entry FROM ducklake.options()
  WHERE scope = 'TABLE' AND scope_entry LIKE 'public.upstream_iso_socr%' ORDER BY option_name, scope_entry;
}

teardown { DROP TABLE IF EXISTS upstream_iso_socr_t, upstream_iso_socr_u; }

# s1 commits first, so the commit of s2 is retried
permutation s2_begin s2_pin s2_set_compression s2_set_row_group_size s2_options s2_insert s1_insert s2_commit check_rows check_options
# a transaction that only changes options writes them as well
permutation s2_begin s2_set_only s2_set_compression s2_commit check_options
