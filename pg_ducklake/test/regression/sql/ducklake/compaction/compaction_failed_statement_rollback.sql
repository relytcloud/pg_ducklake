-- Upstream: test/sql/compaction/compaction_failed_statement_rollback.test
-- A statement that runs a compaction and fails rolls back the metadata writes of its other functions.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_cfsr (i integer) USING ducklake;
INSERT INTO upstream_cfsr VALUES (1);
INSERT INTO upstream_cfsr VALUES (2);

SELECT * FROM ducklake.query($$
    SELECT CAST(Success AS BIGINT) FROM ducklake_set_option('pgducklake', 'target_file_size', '1MB')
    UNION ALL
    SELECT CAST(error(table_name) AS BIGINT)
    FROM ducklake_merge_adjacent_files('pgducklake', 'upstream_cfsr', schema => 'public')
$$);
SELECT count(*) FROM ducklake.options() WHERE option_name = 'target_file_size';

SELECT min(snapshot_id) AS oldest FROM ducklake.ducklake_snapshot \gset
SELECT format($q$
    SELECT snapshot_id FROM ducklake_expire_snapshots('pgducklake', versions => [%s])
    UNION ALL
    SELECT CAST(error(table_name) AS BIGINT)
    FROM ducklake_merge_adjacent_files('pgducklake', 'upstream_cfsr', schema => 'public')
$q$, :oldest) AS expire_and_merge \gset
SELECT * FROM ducklake.query(:'expire_and_merge');
SELECT (SELECT count(*) FROM ducklake.ducklake_snapshot WHERE snapshot_id = :oldest) AS oldest_snapshot,
       (SELECT count(*) FROM ducklake.list_files('upstream_cfsr'::regclass)) AS data_files;

DROP TABLE upstream_cfsr;
