# Upstream: test/sql/issues/issue_1472_expire_open_transaction.test
# Expiring snapshots newer than an open transaction keeps the conflicts of its commit.
setup { CREATE TABLE upstream_iso_1472_t (id integer) USING ducklake; }
setup { CREATE TABLE upstream_iso_1472_other (i integer) USING ducklake; }
setup { CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_iso_1472_t'::regclass); }
setup { CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_iso_1472_other'::regclass); }
setup { INSERT INTO upstream_iso_1472_t VALUES (1), (2); }

session s1
# The session attaches the catalog before its first explicit transaction.
step s1_warm     { SELECT count(*) FROM upstream_iso_1472_other; }
step s1_begin    { BEGIN; }
# A ducklake function opens the transaction in the worker, which pins its DuckLake snapshot.
step s1_pin      { SELECT count(*) > 0 AS pinned FROM ducklake.snapshots(); }
step s1_count    { SELECT count(*) FROM upstream_iso_1472_t; }
step s1_delete1  { DELETE FROM upstream_iso_1472_t WHERE id = 1; }
step s1_delete4  { DELETE FROM upstream_iso_1472_t WHERE id = 4; }
step s1_create   { CREATE TABLE upstream_iso_1472_y (s text) USING ducklake; }
step s1_commit   { COMMIT; }
# A failed COMMIT leaves the PostgreSQL transaction block aborted.
step s1_rollback { ROLLBACK; }

session s2
step s2_insert3  { INSERT INTO upstream_iso_1472_t VALUES (3); }
step s2_insert4  { INSERT INTO upstream_iso_1472_t VALUES (4); }
step s2_insert5  { INSERT INTO upstream_iso_1472_t VALUES (5); }
step s2_merge    { SELECT count(*) AS merges FROM ducklake.merge_adjacent_files('upstream_iso_1472_t'::regclass); }
step s2_other1   { INSERT INTO upstream_iso_1472_other VALUES (1); }
step s2_other2   { INSERT INTO upstream_iso_1472_other VALUES (2); }
step s2_expire   {
  SELECT * FROM ducklake.query('SELECT count(*) > 0 AS expired FROM ducklake_expire_snapshots(''pgducklake'', older_than => now())');
}
step s2_create   { CREATE TABLE upstream_iso_1472_created (i integer) USING ducklake; }
step s2_insert7  { INSERT INTO upstream_iso_1472_created VALUES (7); }
step s2_rows     { SELECT id FROM upstream_iso_1472_t ORDER BY id; }
step s2_created  { SELECT i, (SELECT count(*) FROM upstream_iso_1472_y) AS y_rows FROM upstream_iso_1472_created; }

teardown {
  DROP TABLE IF EXISTS upstream_iso_1472_t, upstream_iso_1472_other, upstream_iso_1472_created, upstream_iso_1472_y;
}

permutation s1_warm s1_begin s1_pin s1_count s2_insert3 s2_merge s2_other1 s2_expire s1_delete1 s1_commit s1_rollback s2_insert4 s1_begin s1_pin s1_count s2_insert5 s2_merge s2_other2 s2_expire s1_delete4 s1_commit s1_rollback s2_rows s1_begin s1_pin s1_count s2_create s2_insert7 s2_expire s1_create s1_commit s2_created
