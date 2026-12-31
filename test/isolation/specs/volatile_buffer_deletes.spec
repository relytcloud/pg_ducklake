# Deletes of flushed rows of a table with a volatile buffer: one tombstone row
# per data file, so writers to the same file wait for each other.

setup
{
  CREATE TABLE iso_vb_del (id int, val text) USING ducklake WITH (ducklake.volatile_buffer = true);
  INSERT INTO iso_vb_del SELECT g, 'r' || g FROM generate_series(1, 5) g;
}
setup { CALL ducklake.flush_volatile_buffer('iso_vb_del'); }

session s1
step s1_begin    { BEGIN; }
step s1_del1     { DELETE FROM iso_vb_del WHERE id = 1; }
step s1_commit   { COMMIT; }
step s1_rollback { ROLLBACK; }

session s2
step s2_del1 { DELETE FROM iso_vb_del WHERE id = 1; }
step s2_del2 { DELETE FROM iso_vb_del WHERE id = 2; }
step s2_upd1 { UPDATE iso_vb_del SET val = 'upd' WHERE id = 1; }
step s2_rows { SELECT * FROM iso_vb_del ORDER BY id; }

teardown
{
  DROP TABLE iso_vb_del;
}

# Different rows of one file: the second writer waits, both succeed
permutation s1_begin s1_del1 s2_del2 s1_commit s2_rows

# The same row: the second writer waits and fails once the first commits
permutation s1_begin s1_del1 s2_del1 s1_commit s2_rows
permutation s1_begin s1_del1 s2_upd1 s1_commit s2_rows

# The same row: the second writer succeeds once the first rolls back
permutation s1_begin s1_del1 s2_del1 s1_rollback s2_rows
