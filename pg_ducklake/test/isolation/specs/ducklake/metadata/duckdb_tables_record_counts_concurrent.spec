# Upstream: test/sql/metadata/duckdb_tables_record_counts_concurrent.test
# PostgreSQL TRUNCATE would wait for the reader's lock, so the writer empties the table with DELETE.
# The reader is REPEATABLE READ: ducklake_table_stats is updated in place, so a READ COMMITTED statement reads the new count.

setup
{
  CREATE TABLE upstream_iso_record_counts USING ducklake AS SELECT g AS i FROM generate_series(0, 9999) AS g;
}

session reader
step r_begin  { BEGIN ISOLATION LEVEL REPEATABLE READ; }
step r_count  { SELECT count(*) FROM upstream_iso_record_counts; }
step r_size   { SELECT * FROM ducklake.query($$ SELECT estimated_size FROM duckdb_tables() WHERE database_name = 'pgducklake' AND table_name = 'upstream_iso_record_counts' $$); }
step r_commit { COMMIT; }

session writer
step w_delete   { DELETE FROM upstream_iso_record_counts; }
step w_size     { SELECT * FROM ducklake.query($$ SELECT estimated_size FROM duckdb_tables() WHERE database_name = 'pgducklake' AND table_name = 'upstream_iso_record_counts' $$); }

teardown
{
  DROP TABLE upstream_iso_record_counts;
}

# the reader keeps its record count across the concurrent delete of every row
permutation r_begin r_count w_delete r_size r_commit w_size r_size
