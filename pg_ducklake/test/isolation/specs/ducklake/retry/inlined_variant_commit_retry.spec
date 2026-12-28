# Upstream: test/sql/retry/inlined_variant_commit_retry.test
# Inlined VARIANT rows are committed when the first commit attempt fails.
setup { DROP TABLE IF EXISTS upstream_iso_variant_retry, upstream_iso_variant_retry_other; }
setup { CALL ducklake.set_option('data_inlining_row_limit', 10); }
setup { CREATE TABLE upstream_iso_variant_retry (id integer, v ducklake.variant) USING ducklake; }
setup { CREATE TABLE upstream_iso_variant_retry_other (i integer) USING ducklake; }

session s1
step s1_begin { BEGIN; }
step s1_insert {
  SELECT ducklake.raw_query($$
    INSERT INTO pgducklake.public.upstream_iso_variant_retry VALUES (1, 42::TINYINT), (2, 'text'::VARIANT)
  $$);
}
step s1_commit { COMMIT; }

session s2
step s2_insert { INSERT INTO upstream_iso_variant_retry_other VALUES (1); }

session checker
step check {
  SELECT * FROM ducklake.query($$
    SELECT id, v::VARCHAR AS v, variant_typeof(v) AS variant_type
    FROM pgducklake.public.upstream_iso_variant_retry ORDER BY id
  $$);
}
step check_files { SELECT count(*) AS data_files FROM ducklake.list_files('upstream_iso_variant_retry'::regclass); }
teardown {
  DROP TABLE IF EXISTS upstream_iso_variant_retry, upstream_iso_variant_retry_other;
  CALL ducklake.set_option('data_inlining_row_limit', 0);
}

permutation s1_begin s1_insert s2_insert s1_commit check check_files
