# Upstream: test/sql/concurrent/concurrent_merge_into_absent_key.test
# Two concurrent MERGEs of a key that does not exist yet: only one may insert it.
setup { DROP TABLE IF EXISTS upstream_iso_merge_absent; }
setup { CREATE TABLE upstream_iso_merge_absent (key integer, writer integer) USING ducklake; }
setup { CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_iso_merge_absent'::regclass); }

session s1
step s1_begin { BEGIN; }
step s1_merge {
  MERGE INTO upstream_iso_merge_absent AS t USING (SELECT 42 AS key, 1 AS writer) AS s ON t.key = s.key
  WHEN MATCHED THEN UPDATE SET writer = s.writer
  WHEN NOT MATCHED THEN INSERT VALUES (s.key, s.writer);
}
step s1_commit { COMMIT; }

session s2
step s2_begin { BEGIN; }
step s2_merge {
  MERGE INTO upstream_iso_merge_absent AS t USING (SELECT 42 AS key, 2 AS writer) AS s ON t.key = s.key
  WHEN MATCHED THEN UPDATE SET writer = s.writer
  WHEN NOT MATCHED THEN INSERT VALUES (s.key, s.writer);
}
step s2_commit { COMMIT; }
step s2_rollback { ROLLBACK; }

session checker
step check { SELECT count(*) FROM upstream_iso_merge_absent WHERE key = 42; }
teardown {
  DROP TABLE IF EXISTS upstream_iso_merge_absent;
  DELETE FROM ducklake.ducklake_metadata WHERE key = 'data_inlining_row_limit' AND scope = 'table';
}

permutation s1_begin s2_begin s1_merge s2_merge s1_commit s2_commit s2_rollback check
