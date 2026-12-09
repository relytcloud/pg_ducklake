-- Upstream: test/sql/delete/delete_file_corrupt.test
-- Scanning a table whose parquet delete file is corrupt fails with a clear error.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CALL ducklake.set_option('write_deletion_vectors', false);
CREATE TABLE upstream_delete_file_corrupt USING ducklake AS
SELECT i::integer AS i FROM generate_series(0, 9) AS g(i);
DELETE FROM upstream_delete_file_corrupt WHERE i = 0;
SELECT sum(i) FROM upstream_delete_file_corrupt;
SELECT ducklake.raw_query($$
    SET VARIABLE upstream_delete_path = (
        SELECT delete_file FROM ducklake_list_files('pgducklake', 'upstream_delete_file_corrupt', schema => 'public'))
$$);
-- A delete file holds the file path and the position of every deleted row.
SELECT ducklake.raw_query($$ COPY (SELECT 42 AS x) TO (getvariable('upstream_delete_path')) (FORMAT PARQUET) $$);
\set VERBOSITY sqlstate
SELECT sum(i) FROM upstream_delete_file_corrupt;
\set VERBOSITY default
SELECT regexp_replace(:'LAST_ERROR_MESSAGE', 'delete file \S+', 'delete file <path>') AS error;
-- The positions must be strictly increasing.
SELECT ducklake.raw_query($$
    COPY (SELECT * FROM (VALUES ('f', 5::BIGINT), ('f', 2::BIGINT)) v(file_path, pos))
    TO (getvariable('upstream_delete_path')) (FORMAT PARQUET)
$$);
SELECT sum(i) FROM upstream_delete_file_corrupt;
SELECT ducklake.raw_query($$ RESET VARIABLE upstream_delete_path $$);
DROP TABLE upstream_delete_file_corrupt;
