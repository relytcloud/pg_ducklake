-- Upstream: test/sql/delete/delete_file_replaced_twice.test
-- A transaction that deletes twice from a file with a committed delete file schedules that delete file.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CALL ducklake.set_option('write_deletion_vectors', false);
CREATE TABLE upstream_delete_replaced_twice (id integer) USING ducklake;
INSERT INTO upstream_delete_replaced_twice SELECT i FROM generate_series(0, 9) AS g(i);
DELETE FROM upstream_delete_replaced_twice WHERE id = 9;
SELECT max(snapshot_id) AS vfirst FROM ducklake.ducklake_snapshot \gset
SELECT ducklake.raw_query($$
    SET VARIABLE upstream_table_dir = (
        SELECT regexp_replace(data_file, '[^/]*$', '')
        FROM ducklake_list_files('pgducklake', 'upstream_delete_replaced_twice', schema => 'public'))
$$);
BEGIN;
DELETE FROM upstream_delete_replaced_twice WHERE id = 1;
DELETE FROM upstream_delete_replaced_twice WHERE id = 3;
DELETE FROM upstream_delete_replaced_twice WHERE id = 5;
COMMIT;
SELECT * FROM ducklake.query($$
    SELECT count(*) AS orphaned
    FROM ducklake_delete_orphaned_files('pgducklake', cleanup_all => true, dry_run => true)
    WHERE starts_with(path, getvariable('upstream_table_dir'))
$$);
SELECT * FROM ducklake.query($$
    SELECT count(*) AS scheduled
    FROM ducklake_cleanup_old_files('pgducklake', cleanup_all => true, dry_run => true)
    WHERE starts_with(path, getvariable('upstream_table_dir'))
$$);
SELECT ducklake.raw_query($$ CALL ducklake_cleanup_old_files('pgducklake', cleanup_all => true) $$);
SELECT * FROM ducklake.query($$
    SELECT count(*) AS delete_files FROM glob(getvariable('upstream_table_dir') || '*-delete.*')
$$);
SELECT id FROM upstream_delete_replaced_twice ORDER BY id;
SELECT r['id']::integer AS id
FROM ducklake.time_travel('upstream_delete_replaced_twice'::regclass, :vfirst) AS r ORDER BY id;
SELECT ducklake.raw_query($$ RESET VARIABLE upstream_table_dir $$);
DROP TABLE upstream_delete_replaced_twice;
