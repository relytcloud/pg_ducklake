# Upstream: test/sql/delete/delete_retry_many_delete_files.test
# A retried commit dates the new deletes of every rewritten delete file to its own snapshot.
setup { CREATE TABLE upstream_iso_delete_retry_many (k integer, i integer) USING ducklake; }
setup { CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_iso_delete_retry_many'::regclass); }
setup { CALL ducklake.set_partition('upstream_iso_delete_retry_many'::regclass, 'k'); }
setup {
  INSERT INTO upstream_iso_delete_retry_many
  SELECT k, i FROM generate_series(0, 59) AS a(k), generate_series(0, 2) AS b(i);
}
setup { DELETE FROM upstream_iso_delete_retry_many WHERE i = 0; }
setup { CREATE TABLE upstream_iso_delete_retry_other (x integer) USING ducklake; }
setup { CREATE TABLE upstream_iso_delete_retry_snap (name text, id bigint); }
setup {
  CREATE FUNCTION upstream_iso_delete_retry_deletions()
  RETURNS TABLE (deletions bigint, snapshots bigint, first_delete_offset bigint) LANGUAGE plpgsql AS $$
  DECLARE base bigint; last bigint;
  BEGIN
    SELECT s.id INTO base FROM upstream_iso_delete_retry_snap s;
    SELECT max(snapshot_id) INTO last FROM ducklake.ducklake_snapshot;
    RETURN QUERY EXECUTE format(
      'SELECT count(*), count(DISTINCT r[''snapshot_id'']::bigint), min(r[''snapshot_id'']::bigint) - %s
       FROM ducklake.table_deletions(''upstream_iso_delete_retry_many''::regclass, %s::bigint, %s::bigint) AS r',
      base, base + 1, last);
  END $$;
}
setup {
  CREATE FUNCTION upstream_iso_delete_retry_before(OUT rows_before bigint, OUT sum_before bigint)
  LANGUAGE plpgsql AS $$
  DECLARE base bigint;
  BEGIN
    SELECT s.id INTO base FROM upstream_iso_delete_retry_snap s;
    EXECUTE format(
      'SELECT count(*), sum(r[''i'']::integer)
       FROM ducklake.time_travel(''upstream_iso_delete_retry_many''::regclass, %s::bigint) AS r', base)
    INTO rows_before, sum_before;
  END $$;
}

session s1
step s1_before { INSERT INTO upstream_iso_delete_retry_snap SELECT 'before', max(snapshot_id) FROM ducklake.ducklake_snapshot; }
step s1_begin  { BEGIN; }
step s1_delete { DELETE FROM upstream_iso_delete_retry_many WHERE i = 1; }
step s1_commit { COMMIT; }

session s2
# Takes the snapshot that s1 expected, so its commit retries.
step s2_insert { INSERT INTO upstream_iso_delete_retry_other VALUES (1); }

session checker
step check_deletions { SELECT * FROM upstream_iso_delete_retry_deletions(); }
step check_before { SELECT * FROM upstream_iso_delete_retry_before(); }
step check_now { SELECT count(*), sum(i) FROM upstream_iso_delete_retry_many; }

teardown {
  DROP FUNCTION IF EXISTS upstream_iso_delete_retry_deletions, upstream_iso_delete_retry_before;
  DROP TABLE IF EXISTS upstream_iso_delete_retry_many, upstream_iso_delete_retry_other, upstream_iso_delete_retry_snap;
}

permutation s1_before s1_begin s1_delete s2_insert s1_commit check_deletions check_before check_now
