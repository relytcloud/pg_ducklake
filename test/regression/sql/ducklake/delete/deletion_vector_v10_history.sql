-- Upstream: test/sql/delete/deletion_vector_v10_history.test
-- Upstream pins DUCKLAKE_VERSION '1.0', where deletes from several snapshots of one file fall back to a parquet
-- delete file. pg_ducklake cannot create a 1.0 catalog here, so this asserts the 1.1 side: a multi-blob puffin.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CALL ducklake.set_option('write_deletion_vectors', true);
CREATE TABLE upstream_dv_v10_history USING ducklake AS
SELECT i AS id FROM generate_series(0, 99) AS g(i);
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_dv_v10_history' AND end_snapshot IS NULL \gset
SELECT max(snapshot_id) AS v_create FROM ducklake.ducklake_snapshot \gset
-- A single delete is one deletion vector.
DELETE FROM upstream_dv_v10_history WHERE id % 10 = 0;
SELECT max(snapshot_id) AS v_d1 FROM ducklake.ducklake_snapshot \gset
SELECT format, delete_count, footer_size FROM ducklake.ducklake_delete_file
WHERE table_id = :tid AND end_snapshot IS NULL;
DELETE FROM upstream_dv_v10_history WHERE id % 10 = 1;
SELECT max(snapshot_id) AS v_d2 FROM ducklake.ducklake_snapshot \gset
SELECT format, delete_count, begin_snapshot = :v_d1 AS begins_at_first_delete FROM ducklake.ducklake_delete_file
WHERE table_id = :tid AND end_snapshot IS NULL;
BEGIN;
DELETE FROM upstream_dv_v10_history WHERE id % 10 = 2;
CREATE TABLE upstream_dv_v10_other (i integer) USING ducklake;
COMMIT;
SELECT max(snapshot_id) AS v_d3 FROM ducklake.ducklake_snapshot \gset
SELECT :v_d3 - :v_d2 AS snapshots_committed;
SELECT format, delete_count, partial_max = :v_d3 AS partial_max_is_last_delete FROM ducklake.ducklake_delete_file
WHERE table_id = :tid AND end_snapshot IS NULL;
SELECT (SELECT count(*) FROM ducklake.time_travel('upstream_dv_v10_history'::regclass, :v_create)) AS at_create,
       (SELECT count(*) FROM ducklake.time_travel('upstream_dv_v10_history'::regclass, :v_d1)) AS at_d1,
       (SELECT count(*) FROM ducklake.time_travel('upstream_dv_v10_history'::regclass, :v_d2)) AS at_d2,
       (SELECT count(*) FROM ducklake.time_travel('upstream_dv_v10_history'::regclass, :v_d3)) AS at_d3;
SELECT r['id']::bigint % 10 AS digit,
       count(*) FILTER (WHERE r['snapshot_id']::bigint = CASE r['id']::bigint % 10
           WHEN 0 THEN :v_d1 WHEN 1 THEN :v_d2 ELSE :v_d3 END) AS dated_to_own_snapshot
FROM ducklake.table_deletions('upstream_dv_v10_history'::regclass, :v_create, :v_d3) AS r
GROUP BY 1 ORDER BY 1;
-- A flush of inlined deletes from several snapshots.
CREATE TABLE upstream_dv_v10_flush USING ducklake AS
SELECT i AS id FROM generate_series(0, 99) AS g(i);
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_dv_v10_flush'::regclass);
DELETE FROM upstream_dv_v10_flush WHERE id = 0;
SELECT max(snapshot_id) AS v_f1 FROM ducklake.ducklake_snapshot \gset
DELETE FROM upstream_dv_v10_flush WHERE id = 1;
SELECT count(*) >= 0 AS flushed FROM ducklake.flush_inlined_data('upstream_dv_v10_flush'::regclass);
SELECT f.format, f.delete_count
FROM ducklake.ducklake_delete_file f JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_dv_v10_flush' AND f.end_snapshot IS NULL;
SELECT (SELECT count(*) FROM ducklake.time_travel('upstream_dv_v10_flush'::regclass, :v_f1)) AS at_f1,
       (SELECT count(*) FROM upstream_dv_v10_flush) AS current;
DROP TABLE upstream_dv_v10_history;
DROP TABLE upstream_dv_v10_other;
DROP TABLE upstream_dv_v10_flush;
DELETE FROM ducklake.ducklake_metadata WHERE key = 'data_inlining_row_limit' AND scope = 'table';
CALL ducklake.set_option('write_deletion_vectors', false);
