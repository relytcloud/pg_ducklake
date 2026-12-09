-- Upstream: test/sql/rewrite_data_files/test_rewrite_max_files.test
-- rewrite_data_files honours the max_compacted_files option.
-- Insertions are not inlined, but deletions are.
CALL ducklake.set_option('data_inlining_row_limit', 1);
CREATE TABLE upstream_rewrite_max_files (key integer) USING ducklake;
INSERT INTO upstream_rewrite_max_files SELECT g FROM generate_series(0, 9) AS g;
INSERT INTO upstream_rewrite_max_files SELECT 10 + g FROM generate_series(0, 9) AS g;
INSERT INTO upstream_rewrite_max_files SELECT 20 + g FROM generate_series(0, 9) AS g;
INSERT INTO upstream_rewrite_max_files SELECT 30 + g FROM generate_series(0, 9) AS g;
INSERT INTO upstream_rewrite_max_files SELECT 40 + g FROM generate_series(0, 9) AS g;
INSERT INTO upstream_rewrite_max_files SELECT 50 + g FROM generate_series(0, 9) AS g;
-- Each file is processed individually (adjacent files are not merged).
CALL ducklake.set_option('target_file_size', '1B', 'upstream_rewrite_max_files'::regclass);
DELETE FROM upstream_rewrite_max_files WHERE key % 10 = 0;
SELECT * FROM ducklake.query($$
    SELECT table_name, files_processed, files_created
    FROM ducklake_rewrite_data_files('pgducklake', 'upstream_rewrite_max_files', schema => 'public',
                                     delete_threshold => 0, max_compacted_files => 1)
$$);
SELECT * FROM ducklake.query($$
    SELECT table_name, files_processed, files_created
    FROM ducklake_rewrite_data_files('pgducklake', 'upstream_rewrite_max_files', schema => 'public',
                                     delete_threshold => 0, max_compacted_files => 2)
$$);
SELECT * FROM ducklake.query($$
    SELECT count(*) AS rewrites, bool_and(files_processed = 1) AS one_processed, bool_and(files_created = 1) AS one_created
    FROM ducklake_rewrite_data_files('pgducklake', 'upstream_rewrite_max_files', schema => 'public',
                                     delete_threshold => 0)
$$);
-- Allow merging of adjacent files.
CALL ducklake.set_option('target_file_size', '512MB', 'upstream_rewrite_max_files'::regclass);
DELETE FROM upstream_rewrite_max_files WHERE key % 10 = 1;
SELECT * FROM ducklake.query($$
    SELECT table_name, files_processed, files_created
    FROM ducklake_rewrite_data_files('pgducklake', 'upstream_rewrite_max_files', schema => 'public',
                                     delete_threshold => 0, max_compacted_files => 2)
$$);
-- max_compacted_files works per table.
CREATE TABLE upstream_rewrite_max_files2 (key integer) USING ducklake;
INSERT INTO upstream_rewrite_max_files2 SELECT g FROM generate_series(0, 9) AS g;
INSERT INTO upstream_rewrite_max_files2 SELECT g + 10 FROM generate_series(0, 9) AS g;
CALL ducklake.set_option('target_file_size', '1B', 'upstream_rewrite_max_files'::regclass);
CALL ducklake.set_option('target_file_size', '1B', 'upstream_rewrite_max_files2'::regclass);
DELETE FROM upstream_rewrite_max_files WHERE key % 10 = 2;
DELETE FROM upstream_rewrite_max_files2 WHERE key % 10 = 2;
SELECT * FROM ducklake.query($$
    SELECT table_name, files_processed, files_created
    FROM ducklake_rewrite_data_files('pgducklake', delete_threshold => 0, max_compacted_files => 1)
    WHERE table_name LIKE 'upstream_rewrite_max_files%' ORDER BY ALL
$$);
SELECT count(*) FROM upstream_rewrite_max_files;
SELECT count(*) FROM upstream_rewrite_max_files2;
-- Input validation.
SELECT ducklake.raw_query($$ CALL ducklake_rewrite_data_files('pgducklake', max_compacted_files => -1) $$);
SELECT ducklake.raw_query($$ CALL ducklake_rewrite_data_files('pgducklake', max_compacted_files => NULL) $$);
SELECT ducklake.raw_query($$ CALL ducklake_rewrite_data_files('pgducklake', max_compacted_files => 0) $$);
DROP TABLE upstream_rewrite_max_files;
DROP TABLE upstream_rewrite_max_files2;
DELETE FROM ducklake.ducklake_metadata WHERE key = 'target_file_size' AND scope = 'table';
CALL ducklake.set_option('data_inlining_row_limit', 0);
