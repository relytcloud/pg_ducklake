# Upstream: test/sql/time_travel/transaction_newer_snapshot.test
# A transaction does not list, time travel to or read the changes of snapshots committed after it started.
# The "No snapshot found at version N" errors are not ported: N is an absolute snapshot id.
setup {
  DROP TABLE IF EXISTS upstream_iso_newer_snapshot;
  CREATE TABLE upstream_iso_newer_snapshot (i integer) USING ducklake;
}
setup { INSERT INTO upstream_iso_newer_snapshot SELECT g FROM generate_series(0, 9) AS g; }
setup {
  DROP TABLE IF EXISTS upstream_iso_newer_snapshot_mark;
  CREATE TABLE upstream_iso_newer_snapshot_mark AS
    SELECT max(snapshot_id) AS base, NULL::timestamptz AS after_insert FROM ducklake.ducklake_snapshot;
  CREATE OR REPLACE FUNCTION upstream_iso_newer_snapshot_query(template text) RETURNS bigint
  LANGUAGE plpgsql AS $$
  DECLARE res bigint; m record;
  BEGIN
    SELECT * INTO m FROM upstream_iso_newer_snapshot_mark;
    EXECUTE replace(replace(replace(template, '$BASE2', (m.base + 2)::text),
                            '$AFTER', quote_literal(m.after_insert) || '::timestamptz'),
                    '$FIRST', (SELECT min(snapshot_id)::text FROM ducklake.ducklake_snapshot))
      INTO res;
    RETURN res;
  END $$;
}

session s1
# Attach the lake before the transactions under test.
setup { SELECT count(*) >= 0 AS attached FROM ducklake.snapshots(); }
step s1_begin    { BEGIN; }
# A ducklake function opens the transaction in the worker, which pins its DuckLake snapshot.
step s1_pin      { SELECT count(*) > 0 AS pinned FROM ducklake.snapshots(); }
step s1_rollback { ROLLBACK; }
step s1_count    { SELECT count(*) FROM upstream_iso_newer_snapshot; }
step s1_visible {
  SELECT count(*) AS rows,
         (SELECT max(r['snapshot_id']::bigint) FROM ducklake.snapshots() AS r)
           - (SELECT base FROM upstream_iso_newer_snapshot_mark) AS newer_snapshots
    FROM upstream_iso_newer_snapshot;
}
step s1_at_time {
  SELECT upstream_iso_newer_snapshot_query(
    'SELECT count(*) FROM ducklake.time_travel(''upstream_iso_newer_snapshot''::regclass, $AFTER)');
}
step s1_changes_time {
  SELECT upstream_iso_newer_snapshot_query(
    'SELECT count(*) FROM ducklake.table_changes(''upstream_iso_newer_snapshot''::regclass,
       ''2000-01-01 00:00:00+00''::timestamptz, $AFTER)');
}
step s1_changes_newer_version {
  SELECT upstream_iso_newer_snapshot_query(
    'SELECT count(*) FROM ducklake.table_changes(''upstream_iso_newer_snapshot''::regclass, $FIRST::bigint, $BASE2::bigint)');
}

session s2
step s2_insert1 { INSERT INTO upstream_iso_newer_snapshot SELECT g FROM generate_series(100, 149) AS g; }
step s2_mark    { UPDATE upstream_iso_newer_snapshot_mark SET after_insert = clock_timestamp(); }
step s2_insert2 { INSERT INTO upstream_iso_newer_snapshot SELECT g FROM generate_series(200, 249) AS g; }

teardown {
  DROP TABLE IF EXISTS upstream_iso_newer_snapshot;
  DROP TABLE IF EXISTS upstream_iso_newer_snapshot_mark;
  DROP FUNCTION IF EXISTS upstream_iso_newer_snapshot_query(text);
}

permutation s1_begin s1_visible s2_insert1 s1_visible s2_mark s1_at_time s1_changes_time s1_rollback s1_begin s1_pin s1_count s2_insert2 s1_visible s1_rollback s1_changes_newer_version s1_visible
