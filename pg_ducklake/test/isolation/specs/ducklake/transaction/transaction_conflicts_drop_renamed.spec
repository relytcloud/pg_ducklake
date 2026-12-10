# Upstream: test/sql/transaction/transaction_conflicts_drop_renamed.test
# A drop or replace and a concurrent rename of the same table never both apply to it.
# PostgreSQL relation locks order the two transactions, so the rename waits and then resolves the name again.
setup
{
  DROP TABLE IF EXISTS upstream_iso_drop_renamed, upstream_iso_drop_renamed_u;
  CALL ducklake.set_option('data_inlining_row_limit', 0);
  CREATE TABLE upstream_iso_drop_renamed (x integer) USING ducklake;
}
setup { INSERT INTO upstream_iso_drop_renamed VALUES (1); }

session s1
step s1_begin    { BEGIN; }
step s1_drop     { DROP TABLE upstream_iso_drop_renamed; }
step s1_recreate { CREATE TABLE upstream_iso_drop_renamed (x integer) USING ducklake; }
step s1_commit   { COMMIT; }

session s2
step s2_begin    { BEGIN; }
step s2_rename   { ALTER TABLE upstream_iso_drop_renamed RENAME TO upstream_iso_drop_renamed_u; }
step s2_insert   { INSERT INTO upstream_iso_drop_renamed VALUES (2); }
step s2_commit   { COMMIT; }

session checker
step check_names {
  SELECT t.table_name FROM ducklake.ducklake_table t
  WHERE t.table_name LIKE 'upstream_iso_drop_renamed%' AND t.end_snapshot IS NULL ORDER BY 1;
}
step check_u { SELECT count(*) FROM upstream_iso_drop_renamed_u; }

teardown { DROP TABLE IF EXISTS upstream_iso_drop_renamed, upstream_iso_drop_renamed_u; }

# the drop commits first, the rename finds no table
permutation s1_begin s1_drop s2_rename s1_commit check_names
# the rename commits first, the drop finds no table
permutation s2_begin s2_rename s1_drop s2_commit check_names check_u
# a replace drops the table too: the waiting rename applies to the replacement
permutation s1_begin s1_drop s1_recreate s2_rename s1_commit check_names check_u
# a drop of a table that another transaction only wrote to still commits
permutation s2_begin s2_insert s1_begin s1_drop s2_commit s1_commit check_names
