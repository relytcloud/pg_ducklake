-- Upstream: test/sql/compaction/merge_rewrite_same_transaction_stats.test
-- A merge and a rewrite in one transaction recompute the table stats from the files once.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_mrsts_t (i integer) USING ducklake;
INSERT INTO upstream_mrsts_t VALUES (1);
INSERT INTO upstream_mrsts_t VALUES (2);
INSERT INTO upstream_mrsts_t VALUES (3), (4);
DELETE FROM upstream_mrsts_t WHERE i = 4;
BEGIN;
SELECT * FROM ducklake.merge_adjacent_files('upstream_mrsts_t'::regclass);
SELECT * FROM ducklake.query($$
    SELECT files_processed, files_created
    FROM ducklake_rewrite_data_files('pgducklake', 'upstream_mrsts_t', schema => 'public', delete_threshold => 0)
$$);
COMMIT;
SELECT table_id AS tid FROM ducklake.ducklake_table WHERE table_name = 'upstream_mrsts_t' AND end_snapshot IS NULL \gset
SELECT record_count,
       file_size_bytes = (SELECT sum(file_size_bytes) FROM ducklake.ducklake_data_file WHERE table_id = :tid AND end_snapshot IS NULL) AS size_matches_live_files
FROM ducklake.ducklake_table_stats WHERE table_id = :tid;
SELECT * FROM ducklake.query($$
    SELECT estimated_size FROM duckdb_tables() WHERE database_name = 'pgducklake' AND table_name = 'upstream_mrsts_t'
$$);
SELECT min_value, max_value FROM ducklake.ducklake_table_column_stats WHERE table_id = :tid;
SELECT count(*), min(i), max(i) FROM upstream_mrsts_t;
DROP TABLE upstream_mrsts_t;
