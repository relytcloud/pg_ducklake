-- Upstream: test/sql/rewrite_data_files/test_rewrite_many_non_candidate_files.test
-- Rewrite deletes should not load or filter unrelated data files.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CALL ducklake.set_option('rewrite_delete_threshold', 0);
-- This table has many small data files, but is unrelated to the deletes.
CREATE TABLE upstream_rewrite_many_files USING ducklake AS SELECT 42 AS id;
SELECT table_id AS many_id FROM ducklake.ducklake_table
WHERE table_name = 'upstream_rewrite_many_files' AND end_snapshot IS NULL \gset
INSERT INTO ducklake.ducklake_data_file
SELECT (data).*
FROM (SELECT json_populate_record(data, json_build_object('data_file_id', 1000000000 + i)) AS data
      FROM ducklake.ducklake_data_file data, generate_series(1, 4999) AS files(i)
      WHERE data.table_id = :many_id) AS copies;
SELECT count(*) FROM ducklake.ducklake_data_file WHERE table_id = :many_id AND end_snapshot IS NULL;
-- A real delete candidate in the same catalog verifies the lookup still performs rewrites.
CREATE TABLE upstream_rewrite_me USING ducklake AS SELECT i AS id FROM generate_series(0, 9) AS g(i);
DELETE FROM upstream_rewrite_me WHERE id = 5;
SELECT r['table_name']::text AS table_name, r['files_processed']::bigint AS files_processed,
       r['files_created']::bigint AS files_created
FROM ducklake.rewrite_data_files() AS r
WHERE r['table_name']::text IN ('upstream_rewrite_me', 'upstream_rewrite_many_files');
SELECT count(*) FROM upstream_rewrite_me;
SELECT count(*) FROM ducklake.ducklake_data_file WHERE table_id = :many_id AND end_snapshot IS NULL;
DELETE FROM ducklake.ducklake_data_file WHERE table_id = :many_id AND data_file_id > 1000000000;
DROP TABLE upstream_rewrite_many_files;
DROP TABLE upstream_rewrite_me;
CALL ducklake.set_option('rewrite_delete_threshold', 0.95);
