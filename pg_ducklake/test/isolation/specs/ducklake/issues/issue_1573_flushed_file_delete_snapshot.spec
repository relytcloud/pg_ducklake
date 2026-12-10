# Upstream: test/sql/issues/issue_1573_flushed_file_delete_snapshot.test
# A delete from a data file flushed in the same transaction is dated to its commit snapshot.
setup { CREATE TABLE upstream_iso_1573f_t2 (id integer) USING ducklake; }
setup { CREATE TABLE upstream_iso_1573f_t3 (id integer) USING ducklake; }
setup { CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_iso_1573f_t2'::regclass); }
setup { CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_iso_1573f_t3'::regclass); }
setup { INSERT INTO upstream_iso_1573f_t3 SELECT g FROM generate_series(0, 4) AS g; }
setup { DELETE FROM upstream_iso_1573f_t3 WHERE id = 0; }
setup { CREATE TABLE upstream_iso_1573f_snap (id bigint); }
setup { INSERT INTO upstream_iso_1573f_snap SELECT max(snapshot_id) FROM ducklake.ducklake_snapshot; }

setup {
  CREATE FUNCTION upstream_iso_1573f_feed(fn text, lo integer, hi integer)
  RETURNS TABLE (snapshot_offset bigint, change_type text, id integer) LANGUAGE plpgsql AS $$
  DECLARE base bigint;
  BEGIN
    SELECT s.id INTO base FROM upstream_iso_1573f_snap s;
    RETURN QUERY EXECUTE format(
      'SELECT r[''snapshot_id'']::bigint - %s, %s, r[''id'']::integer FROM ducklake.%I(%L::regclass, %s::bigint, %s::bigint) AS r ORDER BY 1, 2, 3',
      base, CASE fn WHEN 'table_changes' THEN 'r[''change_type'']::text' ELSE '''delete''::text' END, fn, 'upstream_iso_1573f_t3', base + lo, base + hi);
  END $$;
}
setup {
  CREATE FUNCTION upstream_iso_1573f_at(off integer) RETURNS text LANGUAGE plpgsql AS $$
  DECLARE base bigint; result text;
  BEGIN
    SELECT s.id INTO base FROM upstream_iso_1573f_snap s;
    EXECUTE format(
      'SELECT string_agg(r[''id'']::text, '','' ORDER BY r[''id'']::integer) FROM ducklake.time_travel(%L::regclass, %s::bigint) AS r',
      'upstream_iso_1573f_t3', base + off) INTO result;
    RETURN result;
  END $$;
}

session s1
step s1_begin  { BEGIN; }
step s1_flush  { SELECT count(*) >= 0 AS flushed FROM ducklake.flush_inlined_data('upstream_iso_1573f_t3'::regclass); }
step s1_delete { DELETE FROM upstream_iso_1573f_t3 WHERE id = 1; }
step s1_commit { COMMIT; }

session s2
step s2_insert { INSERT INTO upstream_iso_1573f_t2 VALUES (44); }

session checker
step check_changes { SELECT * FROM upstream_iso_1573f_feed('table_changes', 0, 2); }
step check_travel  { SELECT upstream_iso_1573f_at(1) AS ids; }
step check_delete_file {
  SELECT f.delete_count, f.partial_max - snap.id AS partial_max_offset
  FROM ducklake.ducklake_delete_file f JOIN ducklake.ducklake_table t USING (table_id), upstream_iso_1573f_snap snap
  WHERE t.table_name = 'upstream_iso_1573f_t3' AND f.end_snapshot IS NULL;
}

teardown {
  DROP FUNCTION IF EXISTS upstream_iso_1573f_feed, upstream_iso_1573f_at;
  DROP TABLE IF EXISTS upstream_iso_1573f_t2, upstream_iso_1573f_t3, upstream_iso_1573f_snap;
}

permutation s1_begin s1_flush s1_delete s2_insert s1_commit check_changes check_travel check_delete_file
