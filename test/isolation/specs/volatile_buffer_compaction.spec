# Compaction of a table with a volatile buffer locks the data files it rewrites
# against writers, and leaves files with tombstones alone.

setup
{
  CREATE TABLE iso_vb_cmp (id int, val text) USING ducklake WITH (ducklake.volatile_buffer = true);
  INSERT INTO iso_vb_cmp SELECT g, 'r' || g FROM generate_series(1, 5) g;
}
setup { CALL ducklake.flush_volatile_buffer('iso_vb_cmp'); }
setup { INSERT INTO iso_vb_cmp SELECT g, 'r' || g FROM generate_series(6, 10) g; }
setup { CALL ducklake.flush_volatile_buffer('iso_vb_cmp'); }

session s1
step s1_begin    { BEGIN; }
step s1_merge    { SELECT count(*) > 0 AS merged FROM ducklake.merge_adjacent_files('iso_vb_cmp'::regclass); }
step s1_rewrite  { SELECT count(*) > 0 AS rewritten FROM ducklake.rewrite_data_files('iso_vb_cmp'::regclass); }
step s1_commit   { COMMIT; }
step s1_rollback { ROLLBACK; }

session s2
step s2_begin  { BEGIN; }
step s2_del    { DELETE FROM iso_vb_cmp WHERE id <= 5; }
step s2_commit { COMMIT; }
step s2_flush  { CALL ducklake.flush_volatile_buffer('iso_vb_cmp'); }
step s2_rows   { SELECT count(*), sum(id) FROM iso_vb_cmp; }
step s2_files
{
  SELECT count(*) AS data_files FROM ducklake.ducklake_data_file f JOIN ducklake.ducklake_table t USING (table_id)
  WHERE t.table_name = 'iso_vb_cmp' AND f.end_snapshot IS NULL;
}

teardown
{
  DROP TABLE iso_vb_cmp;
}

# The compaction locks first: the writer waits and fails once its file is gone
permutation s1_begin s1_merge s2_del s1_commit s2_rows s2_files

# The compaction rolls back: the writer goes on
permutation s1_begin s1_merge s2_del s1_rollback s2_rows s2_files

# The writer is first: the compaction waits, then leaves the files alone
permutation s2_begin s2_del s1_merge s2_commit s2_rows s2_files

# Files with tombstones are compacted once a flush has written the tombstones
permutation s2_del s1_merge s2_files s2_flush s1_rewrite s2_rows s2_files
