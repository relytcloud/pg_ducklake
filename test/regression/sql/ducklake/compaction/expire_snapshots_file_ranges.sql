-- Upstream: test/sql/compaction/expire_snapshots_file_ranges.test
-- Expiring snapshots removes exactly the files whose range no remaining snapshot lies in.
CALL ducklake.set_option('data_inlining_row_limit', 0);
SELECT count(*) AS scheduled FROM ducklake.ducklake_files_scheduled_for_deletion \gset
-- snapshot s1
CREATE TABLE upstream_esfr_t (i integer) USING ducklake;
SELECT max(snapshot_id) AS s1 FROM ducklake.ducklake_snapshot \gset
-- snapshots s1+1 and s1+2 add a file each
INSERT INTO upstream_esfr_t VALUES (1);
INSERT INTO upstream_esfr_t VALUES (2);
-- snapshot s1+3 drops the file of snapshot s1+1
DELETE FROM upstream_esfr_t WHERE i = 1;
-- snapshot s1+4 adds a file, s1+5 writes a delete file for it, s1+6 drops both
INSERT INTO upstream_esfr_t VALUES (3), (4);
DELETE FROM upstream_esfr_t WHERE i = 3;
DELETE FROM upstream_esfr_t WHERE i = 4;
-- snapshots s1+7 to s1+9 create, fill and drop a second table
CREATE TABLE upstream_esfr_u (j integer) USING ducklake;
INSERT INTO upstream_esfr_u VALUES (5);
CREATE TEMP TABLE upstream_esfr_ids AS
SELECT table_id FROM ducklake.ducklake_table WHERE table_name IN ('upstream_esfr_t', 'upstream_esfr_u');
DROP TABLE upstream_esfr_u;
SELECT max(snapshot_id) - :s1 AS snapshots_written FROM ducklake.ducklake_snapshot;
CREATE TEMP VIEW upstream_esfr_counts AS
SELECT (SELECT count(*) FROM ducklake.ducklake_data_file WHERE table_id IN (SELECT table_id FROM upstream_esfr_ids)) AS data_files,
       (SELECT count(end_snapshot) FROM ducklake.ducklake_data_file WHERE table_id IN (SELECT table_id FROM upstream_esfr_ids)) AS ended_data_files,
       (SELECT count(*) FROM ducklake.ducklake_delete_file WHERE table_id IN (SELECT table_id FROM upstream_esfr_ids)) AS delete_files;
SELECT * FROM upstream_esfr_counts;
CREATE FUNCTION upstream_esfr_expire(VARIADIC versions bigint[]) RETURNS text LANGUAGE sql AS
$$ SELECT format('SELECT count(*) AS expired FROM ducklake_expire_snapshots(''pgducklake'', versions => [%s])', array_to_string(versions, ', ')) $$;
-- snapshot s1+2 still lies in the range of the dropped file of snapshot s1+1
SELECT upstream_esfr_expire(:s1 + 1) AS q \gset
SELECT * FROM ducklake.query(:'q');
SELECT * FROM upstream_esfr_counts;
SELECT upstream_esfr_expire(:s1 + 2) AS q \gset
SELECT * FROM ducklake.query(:'q');
SELECT * FROM upstream_esfr_counts;
-- snapshot s1+5 keeps the file of snapshot s1+4, whose delete file goes with it
SELECT upstream_esfr_expire(:s1 + 4) AS q \gset
SELECT * FROM ducklake.query(:'q');
SELECT * FROM upstream_esfr_counts;
SELECT upstream_esfr_expire(:s1 + 5) AS q \gset
SELECT * FROM ducklake.query(:'q');
SELECT * FROM upstream_esfr_counts;
-- expiring the snapshots of the dropped table removes its file
SELECT upstream_esfr_expire(:s1 + 7, :s1 + 8) AS q \gset
SELECT * FROM ducklake.query(:'q');
SELECT * FROM upstream_esfr_counts;
SELECT * FROM upstream_esfr_t;
SELECT count(*) - :scheduled AS newly_scheduled FROM ducklake.ducklake_files_scheduled_for_deletion;
DROP VIEW upstream_esfr_counts;
DROP FUNCTION upstream_esfr_expire(bigint[]);
DROP TABLE upstream_esfr_ids;
DROP TABLE upstream_esfr_t;
