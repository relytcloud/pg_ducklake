-- Upstream: test/sql/compaction/merge_adjacent_newer_than.test
-- merge_adjacent_files only considers files written from newer_than on.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_mant_example (key integer, data text) USING ducklake;
CREATE TEMP VIEW upstream_mant_files AS
SELECT f.record_count FROM ducklake.ducklake_data_file f JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_mant_example' AND f.end_snapshot IS NULL;
-- batch 1: two small files
INSERT INTO upstream_mant_example SELECT i, 'batch_1' FROM generate_series(0, 9) AS g(i);
INSERT INTO upstream_mant_example SELECT i + 10, 'batch_1' FROM generate_series(0, 9) AS g(i);
-- a snapshot that acts as the boundary between the two batches
CREATE TABLE upstream_mant_boundary (i integer) USING ducklake;
SELECT to_char(snapshot_time AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US') || '+00' AS batch_boundary FROM ducklake.ducklake_snapshot ORDER BY snapshot_id DESC LIMIT 1 \gset
-- batch 2: two small files written after the boundary
INSERT INTO upstream_mant_example SELECT i + 100, 'batch_2' FROM generate_series(0, 9) AS g(i);
INSERT INTO upstream_mant_example SELECT i + 200, 'batch_2' FROM generate_series(0, 9) AS g(i);
SELECT count(*) FROM upstream_mant_files;
-- only the two batch-2 files are merged
SELECT format($f$
    SELECT schema_name, table_name, files_processed, files_created
    FROM ducklake_merge_adjacent_files('pgducklake', 'upstream_mant_example', schema => 'public', newer_than => TIMESTAMPTZ %L)
$f$, :'batch_boundary') AS q \gset
SELECT * FROM ducklake.query(:'q');
SELECT record_count FROM upstream_mant_files ORDER BY record_count;
SELECT count(*) FROM upstream_mant_example;
-- a boundary in the future excludes all files
SELECT * FROM ducklake.query($$
    SELECT schema_name, table_name, files_processed, files_created
    FROM ducklake_merge_adjacent_files('pgducklake', 'upstream_mant_example', schema => 'public', newer_than => now()::TIMESTAMP + INTERVAL 1 DAY)
$$);
SELECT count(*) FROM upstream_mant_files;
-- a boundary in the distant past includes all files
SELECT * FROM ducklake.query($$
    SELECT schema_name, table_name, files_processed, files_created
    FROM ducklake_merge_adjacent_files('pgducklake', 'upstream_mant_example', schema => 'public', newer_than => now()::TIMESTAMP - INTERVAL 1 DAY)
$$);
SELECT count(*) FROM upstream_mant_files;
-- the catalog-wide invocation also accepts newer_than
INSERT INTO upstream_mant_example SELECT i + 300, 'batch_3' FROM generate_series(0, 9) AS g(i);
INSERT INTO upstream_mant_example SELECT i + 400, 'batch_3' FROM generate_series(0, 9) AS g(i);
SELECT * FROM ducklake.query($$
    SELECT schema_name, table_name, files_processed, files_created
    FROM ducklake_merge_adjacent_files('pgducklake', newer_than => now()::TIMESTAMP - INTERVAL 1 DAY)
    WHERE table_name = 'upstream_mant_example'
$$);
SELECT count(*) FROM upstream_mant_example;
-- newer_than cannot be NULL
SELECT * FROM ducklake.query($$
    SELECT * FROM ducklake_merge_adjacent_files('pgducklake', 'upstream_mant_example', schema => 'public', newer_than => NULL)
$$);
SELECT data, count(*) FROM upstream_mant_example GROUP BY data ORDER BY data;
DROP VIEW upstream_mant_files;
DROP TABLE upstream_mant_example, upstream_mant_boundary;
