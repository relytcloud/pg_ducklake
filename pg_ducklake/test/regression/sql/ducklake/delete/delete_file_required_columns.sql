-- Upstream: test/sql/delete/delete_file_required_columns.test
-- The columns of a delete file are written as required, as the Iceberg position delete spec asks.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CALL ducklake.set_option('write_deletion_vectors', false);
CREATE TABLE upstream_delete_required_columns USING ducklake AS
SELECT i AS id FROM generate_series(0, 99) AS g(i);
DELETE FROM upstream_delete_required_columns WHERE id = 42;
SELECT ducklake.raw_query($$
    SET VARIABLE upstream_delete_glob = (
        SELECT regexp_replace(data_file, '[^/]*$', '') || '*-delete.parquet'
        FROM ducklake_list_files('pgducklake', 'upstream_delete_required_columns', schema => 'public'))
$$);
SELECT * FROM ducklake.query($$
    SELECT name, repetition_type, field_id FROM parquet_schema(getvariable('upstream_delete_glob'))
    WHERE name IN ('file_path', 'pos') ORDER BY ALL
$$);
-- No column of a delete file is optional.
SELECT * FROM ducklake.query($$
    SELECT count(*) AS optional_columns FROM parquet_schema(getvariable('upstream_delete_glob'))
    WHERE repetition_type <> 'REQUIRED'
$$);
SELECT count(*) FROM upstream_delete_required_columns;
-- A delete file written by a flush of inlined deletes has the snapshot column.
CALL ducklake.set_option('data_inlining_row_limit', 10);
DELETE FROM upstream_delete_required_columns WHERE id = 43;
SELECT count(*) AS flushed FROM ducklake.flush_inlined_data('upstream_delete_required_columns'::regclass);
SELECT * FROM ducklake.query($$
    SELECT DISTINCT name, repetition_type FROM parquet_schema(getvariable('upstream_delete_glob'))
    WHERE name = '_ducklake_internal_snapshot_id' ORDER BY ALL
$$);
SELECT * FROM ducklake.query($$
    SELECT count(*) AS optional_columns FROM parquet_schema(getvariable('upstream_delete_glob'))
    WHERE repetition_type <> 'REQUIRED'
$$);
SELECT count(*) FROM upstream_delete_required_columns;
SELECT ducklake.raw_query($$ RESET VARIABLE upstream_delete_glob $$);
DROP TABLE upstream_delete_required_columns;
CALL ducklake.set_option('data_inlining_row_limit', 0);
