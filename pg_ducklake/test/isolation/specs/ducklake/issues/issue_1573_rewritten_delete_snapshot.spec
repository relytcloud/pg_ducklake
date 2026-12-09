# Upstream: test/sql/issues/issue_1573_rewritten_delete_snapshot.test
# A delete that rewrites a delete file is dated to its commit snapshot after a concurrent commit.
setup { CREATE TABLE upstream_iso_1573_t1 (id integer) USING ducklake; }
setup { CREATE TABLE upstream_iso_1573_t2 (id integer) USING ducklake; }
setup { CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_iso_1573_t1'::regclass); }
setup { CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_iso_1573_t2'::regclass); }
setup { INSERT INTO upstream_iso_1573_t1 SELECT g FROM generate_series(0, 9) AS g; }
setup { DELETE FROM upstream_iso_1573_t1 WHERE id = 0; }
setup { CREATE TABLE upstream_iso_1573_snap (id bigint); }
setup { INSERT INTO upstream_iso_1573_snap SELECT max(snapshot_id) FROM ducklake.ducklake_snapshot; }

setup {
  CREATE FUNCTION upstream_iso_1573_feed(fn text, lo integer, hi integer)
  RETURNS TABLE (snapshot_offset bigint, change_type text, id integer) LANGUAGE plpgsql AS $$
  DECLARE base bigint;
  BEGIN
    SELECT s.id INTO base FROM upstream_iso_1573_snap s;
    RETURN QUERY EXECUTE format(
      'SELECT r[''snapshot_id'']::bigint - %s, %s, r[''id'']::integer FROM ducklake.%I(%L::regclass, %s::bigint, %s::bigint) AS r ORDER BY 1, 2, 3',
      base, CASE fn WHEN 'table_changes' THEN 'r[''change_type'']::text' ELSE '''delete''::text' END, fn, 'upstream_iso_1573_t1', base + lo, base + hi);
  END $$;
}
setup {
  CREATE FUNCTION upstream_iso_1573_at(off integer) RETURNS text LANGUAGE plpgsql AS $$
  DECLARE base bigint; result text;
  BEGIN
    SELECT s.id INTO base FROM upstream_iso_1573_snap s;
    EXECUTE format(
      'SELECT string_agg(r[''id'']::text, '','' ORDER BY r[''id'']::integer) FROM ducklake.time_travel(%L::regclass, %s::bigint) AS r',
      'upstream_iso_1573_t1', base + off) INTO result;
    RETURN result;
  END $$;
}

session s1
step s1_begin   { BEGIN; }
step s1_delete1 { DELETE FROM upstream_iso_1573_t1 WHERE id = 1; }
step s1_delete2 { DELETE FROM upstream_iso_1573_t1 WHERE id = 2; }
step s1_update  { UPDATE upstream_iso_1573_t1 SET id = id + 100 WHERE id = 3; }
step s1_commit  { COMMIT; }

session s2
step s2_insert  { INSERT INTO upstream_iso_1573_t2 VALUES (42); }
step s2_insert2 { INSERT INTO upstream_iso_1573_t2 VALUES (43); }

session checker
step check_travel  { SELECT off AS snapshot_offset, upstream_iso_1573_at(off) AS ids FROM generate_series(0, 2) AS off ORDER BY 1; }
step check_changes { SELECT * FROM upstream_iso_1573_feed('table_changes', 0, 2); }
step check_delete_file {
  SELECT f.begin_snapshot - snap.id AS begin_offset, f.delete_count, f.partial_max - snap.id AS partial_max_offset
  FROM ducklake.ducklake_delete_file f JOIN ducklake.ducklake_table t USING (table_id), upstream_iso_1573_snap snap
  WHERE t.table_name = 'upstream_iso_1573_t1' AND f.end_snapshot IS NULL;
}
step check_update  { SELECT * FROM upstream_iso_1573_feed('table_changes', 3, 4); }
step check_before_update { SELECT upstream_iso_1573_at(3) AS ids; }

teardown {
  DROP FUNCTION IF EXISTS upstream_iso_1573_feed, upstream_iso_1573_at;
  DROP TABLE IF EXISTS upstream_iso_1573_t1, upstream_iso_1573_t2, upstream_iso_1573_snap;
}

permutation s1_begin s1_delete1 s1_delete2 s2_insert s1_commit check_travel check_changes check_delete_file s1_begin s1_update s2_insert2 s1_commit check_update check_before_update
