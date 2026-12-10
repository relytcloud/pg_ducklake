-- Upstream: test/sql/compaction/compaction_transient_partition_spec.test
-- Files of a partition spec set and reset in one transaction can be merged and rewritten.
-- Skip: the add_data_files cases; ducklake_add_data_files and COPY ... PARTITION_BY have no PostgreSQL API.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_ctps_t (p integer, v integer) USING ducklake;
-- the files are written directly in the table directory
CALL ducklake.set_option('hive_file_pattern', false, 'upstream_ctps_t'::regclass);
BEGIN;
CALL ducklake.set_partition('upstream_ctps_t'::regclass, 'p');
INSERT INTO upstream_ctps_t VALUES (1, 10), (2, 30), (NULL, 50);
INSERT INTO upstream_ctps_t VALUES (1, 20), (2, 40), (NULL, 60);
CALL ducklake.reset_partition('upstream_ctps_t'::regclass);
COMMIT;
SELECT * FROM ducklake.query($$
    SELECT table_name, sum(files_processed) AS files_processed, sum(files_created) AS files_created
    FROM ducklake_merge_adjacent_files('pgducklake', 'upstream_ctps_t', schema => 'public') GROUP BY ALL
$$);
SELECT * FROM upstream_ctps_t ORDER BY v;
-- the merged files stay in the table directory and keep the spec and their partition values
CREATE VIEW upstream_ctps_files AS
SELECT f.* FROM ducklake.ducklake_data_file f JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_ctps_t' AND t.end_snapshot IS NULL AND f.end_snapshot IS NULL;
SELECT count(*), bool_and(path_is_relative AND path ~ '^[^/]+\.parquet$') AS in_table_dir FROM upstream_ctps_files;
SELECT count(DISTINCT f.partition_id),
       bool_and(f.partition_id IN (SELECT partition_id FROM ducklake.ducklake_partition_info pi WHERE pi.table_id = f.table_id))
FROM upstream_ctps_files f;
SELECT pv.partition_value FROM ducklake.ducklake_file_partition_value pv
JOIN upstream_ctps_files f USING (data_file_id) ORDER BY pv.partition_value NULLS LAST;
DELETE FROM upstream_ctps_t WHERE v = 10;
SELECT * FROM ducklake.query($$
    SELECT count(*) FROM ducklake_rewrite_data_files('pgducklake', 'upstream_ctps_t', schema => 'public', delete_threshold => 0)
$$);
SELECT * FROM upstream_ctps_t WHERE p = 1;
SELECT count(*), bool_and(path_is_relative AND path ~ '^[^/]+\.parquet$') AS in_table_dir FROM upstream_ctps_files;
DROP VIEW upstream_ctps_files;
DROP TABLE upstream_ctps_t;
