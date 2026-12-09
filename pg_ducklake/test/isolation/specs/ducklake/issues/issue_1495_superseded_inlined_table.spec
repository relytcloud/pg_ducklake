# Upstream: test/sql/issues/issue_1495_superseded_inlined_table.test
# Another session keeps working after a flush drops a superseded inlined table.
# The upstream attach pinned to a snapshot (SNAPSHOT_VERSION) has no PostgreSQL equivalent and is omitted.
setup { CREATE TABLE upstream_iso_1495_events (id integer, part integer) USING ducklake; }
setup { CALL ducklake.set_option('data_inlining_row_limit', 100, 'upstream_iso_1495_events'::regclass); }
setup { CREATE TABLE upstream_iso_1495_t (id integer) USING ducklake; }
setup { CALL ducklake.set_option('data_inlining_row_limit', 100, 'upstream_iso_1495_t'::regclass); }
setup { CREATE TABLE upstream_iso_1495_snap (id bigint); }
setup {
  CREATE FUNCTION upstream_iso_1495_at(OUT row_count bigint, OUT id_sum bigint) LANGUAGE plpgsql AS $$
  DECLARE base bigint;
  BEGIN
    SELECT s.id INTO base FROM upstream_iso_1495_snap s;
    EXECUTE format(
      'SELECT count(*), sum(r[''id'']::integer) FROM ducklake.time_travel(''upstream_iso_1495_t''::regclass, %s::bigint) AS r',
      base) INTO row_count, id_sum;
  END $$;
}

session writer
# A deleted row keeps the first inlined table when the partitioning supersedes it.
step w_insert      { INSERT INTO upstream_iso_1495_events VALUES (100, 0); }
step w_delete      { DELETE FROM upstream_iso_1495_events WHERE id = 100; }
step w_partition   { CALL ducklake.set_partition('upstream_iso_1495_events'::regclass, 'part'); }
step w_inlined     {
  SELECT count(*) AS inlined_tables
  FROM ducklake.ducklake_inlined_data_tables i JOIN ducklake.ducklake_table t USING (table_id)
  WHERE t.table_name = 'upstream_iso_1495_events';
}
step w_insert_many { INSERT INTO upstream_iso_1495_events SELECT i, i % 2 FROM generate_series(0, 9) AS g(i); }
step w_flush       { SELECT count(*) >= 0 AS flushed FROM ducklake.flush_inlined_data('upstream_iso_1495_events'::regclass); }
step w_read        { SELECT count(*), sum(id) FROM upstream_iso_1495_events; }
step w_t_insert    { INSERT INTO upstream_iso_1495_t VALUES (1), (2); }
step w_t_snapshot  { INSERT INTO upstream_iso_1495_snap SELECT max(snapshot_id) FROM ducklake.ducklake_snapshot; }
step w_t_alter     { ALTER TABLE upstream_iso_1495_t ADD COLUMN v integer; }
step w_t_flush     { SELECT count(*) >= 0 AS flushed FROM ducklake.flush_inlined_data('upstream_iso_1495_t'::regclass); }

session maintainer
# The maintainer caches both inlined tables.
step m_read        { SELECT count(*) FROM upstream_iso_1495_events; }
step m_delete      { DELETE FROM upstream_iso_1495_events WHERE id < 4; }
step m_sum         { SELECT count(*), sum(id) FROM upstream_iso_1495_events; }
step m_insert      { INSERT INTO upstream_iso_1495_events VALUES (10, 0); }
step m_flush       {
  SELECT r['rows_flushed']::bigint AS rows_flushed
  FROM ducklake.flush_inlined_data('upstream_iso_1495_events'::regclass) AS r;
}
# Time travel reads through an entry cached before its only inlined table was superseded.
step m_travel      { SELECT * FROM upstream_iso_1495_at(); }

teardown {
  DROP FUNCTION IF EXISTS upstream_iso_1495_at;
  DROP TABLE IF EXISTS upstream_iso_1495_events, upstream_iso_1495_t, upstream_iso_1495_snap;
}

permutation w_insert w_delete w_partition w_inlined m_read w_insert_many w_flush w_inlined m_delete m_sum m_insert m_flush w_read w_t_insert w_t_snapshot m_travel w_t_alter w_t_flush m_travel
