# Upstream: test/sql/alter/set_not_null_without_stats.test
# SET NOT NULL checks the rows when the stats cannot rule out NULL values.
# PostgreSQL's ALTER TABLE lock makes the concurrent insert wait for the ALTER instead of
# conflicting with it at commit. STRUCT and MAP columns have no PostgreSQL spelling.
setup {
  DROP TABLE IF EXISTS upstream_iso_snnws_empty, upstream_iso_snnws_nested, upstream_iso_snnws_null, upstream_iso_snnws_c;
  CALL ducklake.set_option('data_inlining_row_limit', 0);
  CREATE TABLE upstream_iso_snnws_empty (i integer) USING ducklake;
  CREATE TABLE upstream_iso_snnws_nested (l integer[]) USING ducklake;
  CREATE TABLE upstream_iso_snnws_null (l integer[]) USING ducklake;
  CREATE TABLE upstream_iso_snnws_c (i integer) USING ducklake;
}
setup { INSERT INTO upstream_iso_snnws_nested VALUES (ARRAY[NULL]::integer[]); }
setup { INSERT INTO upstream_iso_snnws_null VALUES (ARRAY[1]), (NULL); }

session s1
# a table without rows has no stats
step s1_empty_set { ALTER TABLE upstream_iso_snnws_empty ALTER i SET NOT NULL; }
step s1_empty_insert { INSERT INTO upstream_iso_snnws_empty VALUES (NULL); }
# nested columns only have stats for their elements
step s1_nested_set { ALTER TABLE upstream_iso_snnws_nested ALTER l SET NOT NULL; }
step s1_nested_insert { INSERT INTO upstream_iso_snnws_nested VALUES (NULL); }
step s1_nested_rows { SELECT * FROM upstream_iso_snnws_nested; }
step s1_null_set { ALTER TABLE upstream_iso_snnws_null ALTER l SET NOT NULL; }
step s1_begin { BEGIN; }
step s1_set { ALTER TABLE upstream_iso_snnws_c ALTER i SET NOT NULL; }
step s1_commit { COMMIT; }

session s2
step s2_insert { INSERT INTO upstream_iso_snnws_c VALUES (NULL); }

session checker
step check_rows { SELECT count(*) FROM upstream_iso_snnws_c WHERE i IS NULL; }

teardown {
  DROP TABLE IF EXISTS upstream_iso_snnws_empty, upstream_iso_snnws_nested, upstream_iso_snnws_null, upstream_iso_snnws_c;
}

permutation s1_empty_set s1_empty_insert s1_nested_set s1_nested_insert s1_nested_rows s1_null_set
permutation s1_begin s1_set s2_insert s1_commit check_rows
