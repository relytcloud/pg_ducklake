# Upstream: test/sql/transaction/transaction_conflicts_rename.test
# A rename and a concurrent alter, drop or rename of the same table never both apply.
# PostgreSQL relation locks order the two transactions, so the second one fails on the old name.
setup
{
  DROP TABLE IF EXISTS upstream_iso_rename, upstream_iso_rename_a, upstream_iso_rename_b;
  CALL ducklake.set_option('data_inlining_row_limit', 0);
  CREATE TABLE upstream_iso_rename (a integer, b integer) USING ducklake;
}
setup { INSERT INTO upstream_iso_rename VALUES (1, 10), (2, 20); }

session s1
step s1_begin    { BEGIN; }
step s1_rename_a { ALTER TABLE upstream_iso_rename RENAME TO upstream_iso_rename_a; }
step s1_insert   { INSERT INTO upstream_iso_rename VALUES (3, 30); }
step s1_commit   { COMMIT; }

session s2
step s2_begin    { BEGIN; }
step s2_drop_col { ALTER TABLE upstream_iso_rename DROP COLUMN a; }
step s2_drop     { DROP TABLE upstream_iso_rename; }
step s2_rename_b { ALTER TABLE upstream_iso_rename RENAME TO upstream_iso_rename_b; }
step s2_commit   { COMMIT; }
step s2_rollback { ROLLBACK; }

session checker
step check_names {
  SELECT c.relname, (SELECT count(*) FROM pg_attribute a
                     WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped) AS columns
  FROM pg_class c WHERE c.relname LIKE 'upstream_iso_rename%' ORDER BY 1;
}
step check_a { SELECT * FROM upstream_iso_rename_a ORDER BY 1; }
step check_b { SELECT * FROM upstream_iso_rename_b ORDER BY 1; }

teardown { DROP TABLE IF EXISTS upstream_iso_rename, upstream_iso_rename_a, upstream_iso_rename_b; }

# rename, then a concurrent drop column
permutation s1_begin s2_begin s1_rename_a s2_drop_col s1_commit s2_rollback check_names check_a
# rename, then a concurrent drop
permutation s1_begin s2_begin s1_rename_a s2_drop s1_commit s2_rollback check_names check_a
# two concurrent renames
permutation s1_begin s2_begin s1_rename_a s2_rename_b s1_commit s2_rollback check_names check_a
# an insert into a table that another transaction renames still commits
permutation s1_begin s2_begin s1_insert s2_rename_b s1_commit s2_commit check_names check_b
