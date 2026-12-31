# A DuckLake option set in one session reaches the other sessions when its
# transaction commits: with their next statement, or after the transaction
# they have open. Observed through data_inlining_row_limit: at 0 an insert
# writes a data file, above the row count it is inlined.

setup
{
  CALL ducklake.set_option('data_inlining_row_limit', 0);
  CREATE TABLE iso_option_t (id int) USING ducklake;
}

session s1
step s1_begin    { BEGIN; }
step s1_inline   { CALL ducklake.set_option('data_inlining_row_limit', 100); }
step s1_commit   { COMMIT; }
step s1_rollback { ROLLBACK; }
step s1_insert   { INSERT INTO iso_option_t VALUES (10); }

session s2
step s2_begin  { BEGIN; }
step s2_insert { INSERT INTO iso_option_t VALUES (1); }
step s2_commit { COMMIT; }
step s2_limit  { SELECT value FROM ducklake.options() WHERE option_name = 'data_inlining_row_limit' AND scope = 'GLOBAL'; }
step s2_rows {
  SELECT (SELECT count(*) FROM iso_option_t) AS total, coalesce(sum(ddf.record_count), 0) AS in_files
  FROM ducklake.ducklake_data_file ddf
  JOIN ducklake.ducklake_table dt ON ddf.table_id = dt.table_id
  WHERE dt.table_name = 'iso_option_t' AND dt.end_snapshot IS NULL;
}

teardown
{
  DROP TABLE iso_option_t;
  CALL ducklake.set_option('data_inlining_row_limit', 0);
}

# s2 has loaded limit 0; after s1 commits 100, s2 and s1 both inline
permutation s2_insert s2_rows s1_inline s2_insert s1_insert s2_rows

# not before s1 commits
permutation s2_insert s1_begin s1_inline s2_insert s2_rows s1_commit s2_insert s2_rows

# a transaction that has written keeps its limit until it ends
permutation s2_begin s2_insert s1_inline s2_insert s2_commit s2_rows s2_insert s2_rows

# a rolled back change reaches nobody
permutation s2_insert s1_begin s1_inline s1_rollback s2_limit s2_insert s1_insert s2_rows
