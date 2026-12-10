-- Upstream: test/sql/rewrite_data_files/test_rewrite_after_partition_evolution.test
-- Rewriting a file repeatedly after partition evolution remains valid.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CALL ducklake.set_option('rewrite_delete_threshold', 0);
SELECT ducklake.raw_query($$
    SET VARIABLE upstream_first_snapshot = (SELECT max(snapshot_id) + 1 FROM ducklake_snapshots('pgducklake'))
$$);
CREATE TABLE upstream_rewrite_evolution (source text, dt date, v integer) USING ducklake;
CALL ducklake.set_partition('upstream_rewrite_evolution'::regclass, 'source');
INSERT INTO upstream_rewrite_evolution VALUES
    ('same', DATE '2026-01-01', 1), ('same', DATE '2026-01-01', 2), ('same', DATE '2026-01-01', 3);
CALL ducklake.set_partition('upstream_rewrite_evolution'::regclass, 'source', 'year(dt)', 'month(dt)');
DELETE FROM upstream_rewrite_evolution WHERE v = 1;
SELECT ducklake.raw_query($$
    SET VARIABLE upstream_expired = (
        SELECT list(snapshot_id) FROM ducklake_snapshots('pgducklake')
        WHERE snapshot_id >= getvariable('upstream_first_snapshot'))
$$);
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.rewrite_data_files('upstream_rewrite_evolution'::regclass) AS r;
-- Expire every snapshot of this table older than the rewrite.
SELECT * FROM ducklake.query($$
    SELECT count(*) >= 5 AS expired
    FROM ducklake_expire_snapshots('pgducklake', versions => getvariable('upstream_expired'))
$$);
DELETE FROM upstream_rewrite_evolution WHERE v = 2;
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.rewrite_data_files('upstream_rewrite_evolution'::regclass) AS r;
SELECT v FROM upstream_rewrite_evolution ORDER BY v;

-- A partition change with the same number of fields must use the old field name.
CREATE TABLE upstream_rewrite_same_cardinality (source text, id text, v integer) USING ducklake;
BEGIN;
CALL ducklake.set_partition('upstream_rewrite_same_cardinality'::regclass, 'source');
INSERT INTO upstream_rewrite_same_cardinality VALUES ('old', 'new', 1), ('old', 'new', 2), ('old', 'new', 3);
CALL ducklake.set_partition('upstream_rewrite_same_cardinality'::regclass, 'id');
COMMIT;
SELECT count(*) AS files_with_unknown_partition
FROM ducklake.ducklake_data_file f JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_rewrite_same_cardinality' AND f.partition_id IS NOT NULL
  AND f.partition_id NOT IN (SELECT partition_id FROM ducklake.ducklake_partition_info);
DELETE FROM upstream_rewrite_same_cardinality WHERE v = 1;
SELECT count(*) AS rewrites FROM ducklake.rewrite_data_files('upstream_rewrite_same_cardinality'::regclass);
DELETE FROM upstream_rewrite_same_cardinality WHERE v = 2;
SELECT count(*) AS rewrites FROM ducklake.rewrite_data_files('upstream_rewrite_same_cardinality'::regclass);
SELECT r['data_file']::text LIKE '%/source=old/%' AS in_old_partition_dir
FROM ducklake.list_files('upstream_rewrite_same_cardinality'::regclass) AS r;
SELECT v FROM upstream_rewrite_same_cardinality;

-- Path construction must still resolve an old partition field after it has been dropped from the current schema.
CREATE TABLE upstream_rewrite_dropped_field (source text, v integer) USING ducklake;
CALL ducklake.set_partition('upstream_rewrite_dropped_field'::regclass, 'source');
INSERT INTO upstream_rewrite_dropped_field VALUES ('old', 1), ('old', 2), ('old', 3);
CALL ducklake.reset_partition('upstream_rewrite_dropped_field'::regclass);
ALTER TABLE upstream_rewrite_dropped_field DROP COLUMN source;
DELETE FROM upstream_rewrite_dropped_field WHERE v = 1;
SELECT count(*) AS rewrites FROM ducklake.rewrite_data_files('upstream_rewrite_dropped_field'::regclass);
DELETE FROM upstream_rewrite_dropped_field WHERE v = 2;
SELECT count(*) AS rewrites FROM ducklake.rewrite_data_files('upstream_rewrite_dropped_field'::regclass);
SELECT r['data_file']::text LIKE '%/source=old/%' AS in_old_partition_dir
FROM ducklake.list_files('upstream_rewrite_dropped_field'::regclass) AS r;
SELECT v FROM upstream_rewrite_dropped_field;
SELECT ducklake.raw_query($$ RESET VARIABLE upstream_first_snapshot $$);
SELECT ducklake.raw_query($$ RESET VARIABLE upstream_expired $$);
DROP TABLE upstream_rewrite_evolution;
DROP TABLE upstream_rewrite_same_cardinality;
DROP TABLE upstream_rewrite_dropped_field;
CALL ducklake.set_option('rewrite_delete_threshold', 0.95);
