# Upstream: test/sql/transaction/partition_commit_retry_remap.test
# Data files keep a valid partition id when their commit follows a concurrent snapshot.
setup
{
  DROP TABLE IF EXISTS upstream_iso_partition_retry, upstream_iso_partition_unrelated, upstream_iso_partition_anchor;
  CALL ducklake.set_option('data_inlining_row_limit', 0);
  CREATE TABLE upstream_iso_partition_anchor (i integer) USING ducklake;
}

session s1
step s1_begin       { BEGIN; }
step s1_create      { CREATE TABLE upstream_iso_partition_retry (id integer, source text, value integer) USING ducklake; }
step s1_part_source { CALL ducklake.set_partition('upstream_iso_partition_retry'::regclass, 'source'); }
step s1_part_id     { CALL ducklake.set_partition('upstream_iso_partition_retry'::regclass, 'id'); }
step s1_delete      { DELETE FROM upstream_iso_partition_retry WHERE source IN ('google_ads_data_hub'); }
step s1_insert      {
  INSERT INTO upstream_iso_partition_retry VALUES
    (1, 'google_ads_data_hub', 10), (2, 'google_ads_data_hub', 20), (3, 'bing', 30);
}
step s1_commit      { COMMIT; }
step s1_count       { SELECT count(*) FROM upstream_iso_partition_retry; }

session s2
step s2_create { CREATE TABLE upstream_iso_partition_unrelated (i integer) USING ducklake; }
step s2_insert { INSERT INTO upstream_iso_partition_unrelated VALUES (1); }

session checker
step check_partitions {
  SELECT count(*) AS files, count(f.partition_id) AS partitioned_files,
         count(*) FILTER (WHERE f.partition_id IS NOT NULL AND NOT EXISTS (
           SELECT 1 FROM ducklake.ducklake_partition_info p WHERE p.partition_id = f.partition_id)) AS unknown_partition
  FROM ducklake.ducklake_data_file f
  JOIN ducklake.ducklake_table t ON t.table_id = f.table_id AND t.end_snapshot IS NULL
  WHERE t.table_name = 'upstream_iso_partition_retry';
}

teardown { DROP TABLE IF EXISTS upstream_iso_partition_retry, upstream_iso_partition_unrelated, upstream_iso_partition_anchor; }

permutation s1_begin s1_create s1_part_source s1_delete s1_insert s2_create s1_commit s1_count check_partitions s1_begin s1_part_id s1_insert s2_insert s1_commit s1_count check_partitions
