-- Upstream: test/sql/delete/deletion_vector_corrupt_file.test
-- Scanning a table whose deletion vector file is corrupt fails with a clear error.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CALL ducklake.set_option('write_deletion_vectors', true);
CREATE TABLE upstream_dv_corrupt USING ducklake AS
SELECT i::integer AS i FROM generate_series(0, 9) AS g(i);
-- A single delete is written as a bare deletion vector.
DELETE FROM upstream_dv_corrupt WHERE i = 0;
SELECT ducklake.raw_query($$
    SET VARIABLE upstream_dv_snapshot = (SELECT max(snapshot_id) FROM ducklake_snapshots('pgducklake'))
$$);
SELECT ducklake.raw_query($$
    SET VARIABLE upstream_dv_path = (
        SELECT delete_file FROM ducklake_list_files('pgducklake', 'upstream_dv_corrupt', schema => 'public'))
$$);
SELECT ducklake.raw_query($$
    SET VARIABLE upstream_dv = (SELECT content FROM read_blob(getvariable('upstream_dv_path')))
$$);
-- Puffin container: magic, blobs, magic, footer payload, payload size (little-endian), flags, magic.
SELECT ducklake.raw_query($$
    CREATE OR REPLACE TEMP MACRO upstream_puffin_file(blobs, footer) AS
        'PFA1'::BLOB || blobs || 'PFA1'::BLOB || encode(footer)
        || from_hex(printf('%02x%02x0000', strlen(footer) % 256, strlen(footer) // 256))
        || '\x00\x00\x00\x00PFA1'::BLOB
$$);
-- Metadata of a blob that holds the deletion vector.
SELECT ducklake.raw_query($$
    CREATE OR REPLACE TEMP MACRO upstream_blob_meta(blob_type, properties) AS
        printf('{"type":"%s","fields":[],"offset":4,"length":%d%s}', blob_type,
               octet_length(getvariable('upstream_dv')), properties)
$$);
-- A well-formed container around the deletion vector is read like the bare deletion vector.
SELECT ducklake.raw_query($$
    COPY (SELECT upstream_puffin_file(getvariable('upstream_dv'), '{"blobs":[' || upstream_blob_meta('deletion-vector-v1',
        printf(',"properties":{"ducklake-snapshot-id":"%d"}', getvariable('upstream_dv_snapshot'))) || ']}'))
    TO (getvariable('upstream_dv_path')) (FORMAT BLOB)
$$);
SELECT sum(i) FROM upstream_dv_corrupt;
\set VERBOSITY sqlstate
-- Bytes after the checksum of a bare deletion vector.
SELECT ducklake.raw_query($$
    COPY (SELECT getvariable('upstream_dv') || '\x00'::BLOB) TO (getvariable('upstream_dv_path')) (FORMAT BLOB)
$$);
SELECT sum(i) FROM upstream_dv_corrupt;
SELECT :'LAST_ERROR_MESSAGE' LIKE '%unexpected trailing bytes%' AS expected_error;
-- A checksum that does not match the deletion vector.
SELECT ducklake.raw_query($$
    COPY (SELECT getvariable('upstream_dv')[1:octet_length(getvariable('upstream_dv')) - 4] || '\x00\x00\x00\x00'::BLOB)
    TO (getvariable('upstream_dv_path')) (FORMAT BLOB)
$$);
SELECT sum(i) FROM upstream_dv_corrupt;
SELECT :'LAST_ERROR_MESSAGE' LIKE '%does not match computed checksum%' AS expected_error;
-- Blobs of other types are skipped, which leaves no deletion vector.
SELECT ducklake.raw_query($$
    COPY (SELECT upstream_puffin_file(getvariable('upstream_dv'),
        '{"blobs":[' || upstream_blob_meta('apache-datasketches-theta-v1', '') || ']}'))
    TO (getvariable('upstream_dv_path')) (FORMAT BLOB)
$$);
SELECT sum(i) FROM upstream_dv_corrupt;
SELECT :'LAST_ERROR_MESSAGE' LIKE '%does not contain any deletion vectors%' AS expected_error;
-- Either every deletion vector of a container has a snapshot, or none has.
SELECT ducklake.raw_query($$
    COPY (SELECT upstream_puffin_file(getvariable('upstream_dv'), '{"blobs":[' || upstream_blob_meta('deletion-vector-v1',
        ',"properties":{"ducklake-snapshot-id":"1"}') || ',' || upstream_blob_meta('deletion-vector-v1', '') || ']}'))
    TO (getvariable('upstream_dv_path')) (FORMAT BLOB)
$$);
SELECT sum(i) FROM upstream_dv_corrupt;
SELECT :'LAST_ERROR_MESSAGE' LIKE '%mixes deletion vectors with and without a snapshot%' AS expected_error;
-- The snapshot of a deletion vector must be a number.
SELECT ducklake.raw_query($$
    COPY (SELECT upstream_puffin_file(getvariable('upstream_dv'), '{"blobs":[' || upstream_blob_meta('deletion-vector-v1',
        ',"properties":{"ducklake-snapshot-id":"two"}') || ']}'))
    TO (getvariable('upstream_dv_path')) (FORMAT BLOB)
$$);
SELECT sum(i) FROM upstream_dv_corrupt;
SELECT :'LAST_ERROR_MESSAGE' LIKE '%invalid ducklake-snapshot-id property "two"%' AS expected_error;
\set VERBOSITY default
SELECT ducklake.raw_query($$ DROP MACRO upstream_puffin_file $$);
SELECT ducklake.raw_query($$ DROP MACRO upstream_blob_meta $$);
SELECT ducklake.raw_query($$ RESET VARIABLE upstream_dv $$);
SELECT ducklake.raw_query($$ RESET VARIABLE upstream_dv_path $$);
SELECT ducklake.raw_query($$ RESET VARIABLE upstream_dv_snapshot $$);
DROP TABLE upstream_dv_corrupt;
CALL ducklake.set_option('write_deletion_vectors', false);
