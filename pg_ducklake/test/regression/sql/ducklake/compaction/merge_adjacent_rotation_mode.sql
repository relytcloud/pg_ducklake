-- Upstream: test/sql/compaction/merge_adjacent_rotation_mode.test
-- merge_adjacent keeps positional row ids for adjacent files and embeds row ids for non-adjacent files.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_marm_adj (id integer, v integer) USING ducklake;
INSERT INTO upstream_marm_adj SELECT i, i * 2 FROM generate_series(0, 999) AS g(i);
INSERT INTO upstream_marm_adj SELECT i, i * 2 FROM generate_series(1000, 1999) AS g(i);
INSERT INTO upstream_marm_adj SELECT i, i * 2 FROM generate_series(2000, 2999) AS g(i);
SELECT * FROM ducklake.merge_adjacent_files('upstream_marm_adj'::regclass);
-- the merged file keeps a positional row_id_start
SELECT count(*), count(*) FILTER (WHERE f.row_id_start IS NOT NULL) = count(*) AS positional
FROM ducklake.ducklake_data_file f JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_marm_adj' AND f.end_snapshot IS NULL;
SELECT sum(id), sum(ducklake.rowid()) FROM upstream_marm_adj;
-- files of two partitions interleave, so the merged files embed their row ids
CREATE TABLE upstream_marm_nonadj (pk integer, id integer, v integer) USING ducklake;
CALL ducklake.set_partition('upstream_marm_nonadj'::regclass, 'pk');
INSERT INTO upstream_marm_nonadj SELECT 0, i, i * 2 FROM generate_series(0, 999) AS g(i);
INSERT INTO upstream_marm_nonadj SELECT 1, i, i * 2 FROM generate_series(1000, 1999) AS g(i);
INSERT INTO upstream_marm_nonadj SELECT 0, i, i * 2 FROM generate_series(2000, 2999) AS g(i);
INSERT INTO upstream_marm_nonadj SELECT 1, i, i * 2 FROM generate_series(3000, 3999) AS g(i);
SELECT * FROM ducklake.query($$
    SELECT sum(files_processed) AS files_processed, sum(files_created) AS files_created
    FROM ducklake_merge_adjacent_files('pgducklake', 'upstream_marm_nonadj', schema => 'public')
$$);
SELECT count(*), count(*) FILTER (WHERE f.row_id_start IS NULL) = count(*) AS embedded
FROM ducklake.ducklake_data_file f JOIN ducklake.ducklake_table t USING (table_id)
JOIN ducklake.ducklake_file_partition_value pv ON pv.data_file_id = f.data_file_id
WHERE t.table_name = 'upstream_marm_nonadj' AND f.end_snapshot IS NULL;
SELECT sum(id), sum(ducklake.rowid()) FROM upstream_marm_nonadj;
DROP TABLE upstream_marm_adj, upstream_marm_nonadj;
