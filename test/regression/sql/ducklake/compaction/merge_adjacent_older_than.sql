-- Upstream: test/sql/compaction/merge_adjacent_older_than.test
-- merge_adjacent_files only considers files written before older_than.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_maot_example (key integer, data text) USING ducklake;
CREATE TEMP VIEW upstream_maot_files AS
SELECT min(e.data) AS data, count(*) AS rows FROM upstream_maot_example e GROUP BY ducklake.filename();
INSERT INTO upstream_maot_example SELECT i, 'batch_1' FROM generate_series(0, 9) AS g(i);
INSERT INTO upstream_maot_example SELECT i + 10, 'batch_1' FROM generate_series(0, 9) AS g(i);
CREATE TABLE upstream_maot_boundary_1 (i integer) USING ducklake;
SELECT to_char(snapshot_time AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US') || '+00' AS boundary_1 FROM ducklake.ducklake_snapshot ORDER BY snapshot_id DESC LIMIT 1 \gset
INSERT INTO upstream_maot_example SELECT i + 100, 'batch_2' FROM generate_series(0, 9) AS g(i);
INSERT INTO upstream_maot_example SELECT i + 200, 'batch_2' FROM generate_series(0, 9) AS g(i);
CREATE TABLE upstream_maot_boundary_2 (i integer) USING ducklake;
SELECT to_char(snapshot_time AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US') || '+00' AS boundary_2 FROM ducklake.ducklake_snapshot ORDER BY snapshot_id DESC LIMIT 1 \gset
INSERT INTO upstream_maot_example SELECT i + 300, 'batch_3' FROM generate_series(0, 9) AS g(i);
INSERT INTO upstream_maot_example SELECT i + 400, 'batch_3' FROM generate_series(0, 9) AS g(i);
-- combined with newer_than, only the batch-2 files are merged
SELECT format($f$
    SELECT schema_name, table_name, files_processed, files_created
    FROM ducklake_merge_adjacent_files('pgducklake', 'upstream_maot_example', schema => 'public',
                                       newer_than => TIMESTAMPTZ %L, older_than => TIMESTAMPTZ %L)
$f$, :'boundary_1', :'boundary_2') AS q \gset
SELECT * FROM ducklake.query(:'q');
SELECT * FROM upstream_maot_files ORDER BY data, rows;
-- only files written before the boundary are merged
SELECT format($f$
    SELECT schema_name, table_name, files_processed, files_created
    FROM ducklake_merge_adjacent_files('pgducklake', 'upstream_maot_example', schema => 'public', older_than => TIMESTAMPTZ %L)
$f$, :'boundary_1') AS q \gset
SELECT * FROM ducklake.query(:'q');
SELECT * FROM upstream_maot_files ORDER BY data, rows;
-- a boundary in the distant past excludes all files
SELECT * FROM ducklake.query($$
    SELECT schema_name, table_name, files_processed, files_created
    FROM ducklake_merge_adjacent_files('pgducklake', older_than => now()::TIMESTAMP - INTERVAL 1 DAY)
    WHERE table_name = 'upstream_maot_example'
$$);
-- a boundary in the future includes all files
SELECT * FROM ducklake.query($$
    SELECT schema_name, table_name, files_processed, files_created
    FROM ducklake_merge_adjacent_files('pgducklake', older_than => now()::TIMESTAMP + INTERVAL 1 DAY)
    WHERE table_name = 'upstream_maot_example'
$$);
SELECT data, count(*) FROM upstream_maot_example GROUP BY data ORDER BY data;
SELECT * FROM ducklake.query($$
    SELECT * FROM ducklake_merge_adjacent_files('pgducklake', 'upstream_maot_example', schema => 'public', older_than => NULL)
$$);
SELECT format($f$
    SELECT * FROM ducklake_merge_adjacent_files('pgducklake', 'upstream_maot_example', schema => 'public',
                                                newer_than => TIMESTAMPTZ %L, older_than => TIMESTAMPTZ %L)
$f$, :'boundary_2', :'boundary_1') AS q \gset
SELECT * FROM ducklake.query(:'q');
DROP VIEW upstream_maot_files;
DROP TABLE upstream_maot_example, upstream_maot_boundary_1, upstream_maot_boundary_2;
