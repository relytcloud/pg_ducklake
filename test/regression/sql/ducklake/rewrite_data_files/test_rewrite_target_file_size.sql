-- Upstream: test/sql/rewrite_data_files/test_rewrite_target_file_size.test
-- rewrite_data_files respects target_file_size.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CALL ducklake.set_option('rewrite_delete_threshold', 0);
CREATE TABLE upstream_rewrite_target_size (id integer, str text) USING ducklake;
CALL ducklake.set_option('target_file_size', '4KB', 'upstream_rewrite_target_size'::regclass);
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_rewrite_target_size' AND end_snapshot IS NULL \gset
-- Create four data files.
INSERT INTO upstream_rewrite_target_size SELECT i, concat('thisisastring', i) FROM generate_series(0, 999) AS g(i);
INSERT INTO upstream_rewrite_target_size SELECT 1000 + i, concat('thisisalsoastring', i) FROM generate_series(0, 999) AS g(i);
INSERT INTO upstream_rewrite_target_size SELECT 2000 + i, concat('thisisastringtoo', i) FROM generate_series(0, 999) AS g(i);
INSERT INTO upstream_rewrite_target_size SELECT 3000 + i, concat('thisisafinalstring', i) FROM generate_series(0, 999) AS g(i);
SELECT count(*) FROM ducklake.ducklake_data_file WHERE table_id = :tid AND end_snapshot IS NULL;
-- Delete one row from each of the first three files (inlined deletes).
DELETE FROM upstream_rewrite_target_size WHERE id % 1000 = 0 AND id < 3000;
-- Each file is rewritten separately due to the small target_file_size.
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.rewrite_data_files('upstream_rewrite_target_size'::regclass) AS r;
SELECT count(*) FROM ducklake.ducklake_data_file WHERE table_id = :tid AND end_snapshot IS NULL;
SELECT count(*) FROM ducklake.ducklake_delete_file WHERE table_id = :tid AND end_snapshot IS NULL;
-- Delete all but one row from the first three files (so that they are merged together).
DELETE FROM upstream_rewrite_target_size WHERE id < 3000 AND id % 1000 != 1;
-- Also delete one row from the final file so that it is compacted (but not merged).
DELETE FROM upstream_rewrite_target_size WHERE id = 3000;
SELECT count(*) >= 3 AS has_delete_files FROM ducklake.ducklake_delete_file WHERE table_id = :tid AND end_snapshot IS NULL;
-- The first three files are merged because their estimated size is below target_file_size.
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.rewrite_data_files('upstream_rewrite_target_size'::regclass) AS r ORDER BY 1, 2;
SELECT count(*) FROM upstream_rewrite_target_size;
SELECT * FROM upstream_rewrite_target_size ORDER BY id LIMIT 4;
DROP TABLE upstream_rewrite_target_size;
DELETE FROM ducklake.ducklake_metadata WHERE key = 'target_file_size' AND scope = 'table';
CALL ducklake.set_option('rewrite_delete_threshold', 0.95);
CALL ducklake.set_option('data_inlining_row_limit', 0);
