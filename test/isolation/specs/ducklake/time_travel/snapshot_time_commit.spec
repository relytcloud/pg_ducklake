# Upstream: test/sql/time_travel/snapshot_time_commit.test
# The snapshot time is the time of the commit, not of the first metadata access of its transaction.
setup {
  DROP TABLE IF EXISTS upstream_iso_snapshot_time;
  CREATE TABLE upstream_iso_snapshot_time (i integer) USING ducklake;
}
setup { INSERT INTO upstream_iso_snapshot_time VALUES (0); }
setup {
  DROP TABLE IF EXISTS upstream_iso_snapshot_time_mark;
  CREATE TABLE upstream_iso_snapshot_time_mark (tmid timestamptz);
  CREATE OR REPLACE FUNCTION upstream_iso_snapshot_time_at(ts timestamptz) RETURNS text
  LANGUAGE plpgsql AS $$
  DECLARE res text;
  BEGIN
    EXECUTE format('SELECT string_agg(r[''i'']::text, '','' ORDER BY r[''i'']::integer)
                    FROM ducklake.time_travel(''upstream_iso_snapshot_time''::regclass, %L::timestamptz) AS r', ts)
      INTO res;
    RETURN res;
  END $$;
  CREATE OR REPLACE FUNCTION upstream_iso_snapshot_time_changes(ts timestamptz) RETURNS text
  LANGUAGE plpgsql AS $$
  DECLARE res text;
  BEGIN
    EXECUTE format('SELECT string_agg(r[''i'']::text, '','' ORDER BY r[''i'']::integer)
                    FROM ducklake.table_changes(''upstream_iso_snapshot_time''::regclass, %L::timestamptz, %L::timestamptz) AS r',
                   ts, clock_timestamp())
      INTO res;
    RETURN res;
  END $$;
}

session writer
step w_begin  { BEGIN; }
step w_insert { INSERT INTO upstream_iso_snapshot_time VALUES (1); }
step w_commit { COMMIT; }

session reader
# tmid lies between the insert of the writer and its commit
step r_mark {
  INSERT INTO upstream_iso_snapshot_time_mark
    SELECT clock_timestamp() FROM pg_sleep(0.05);
}
step r_read { SELECT i FROM upstream_iso_snapshot_time ORDER BY i; }
step r_wait { SELECT pg_sleep(0.05) IS NOT NULL AS waited; }
step r_snapshot_time {
  SELECT max(snapshot_time) > (SELECT tmid FROM upstream_iso_snapshot_time_mark)
           AS committed_after_mark
    FROM ducklake.ducklake_snapshot;
}
step r_at_mark {
  SELECT upstream_iso_snapshot_time_at(tmid) AS rows_at_mark
    FROM upstream_iso_snapshot_time_mark;
}
step r_changes {
  SELECT upstream_iso_snapshot_time_changes(tmid) AS changes_since_mark
    FROM upstream_iso_snapshot_time_mark;
}

teardown {
  DROP TABLE IF EXISTS upstream_iso_snapshot_time;
  DROP TABLE IF EXISTS upstream_iso_snapshot_time_mark;
  DROP FUNCTION IF EXISTS upstream_iso_snapshot_time_at(timestamptz);
  DROP FUNCTION IF EXISTS upstream_iso_snapshot_time_changes(timestamptz);
}

permutation w_begin w_insert r_mark r_read r_wait w_commit r_snapshot_time r_at_mark r_changes
