-- Upstream: test/sql/compaction/merge_adjacent_empty_tables.test
-- Catalog-wide compaction skips tables without live data files.
-- Skip: the DuckLakeMetadata query log that shows which file lists are read is not exposed.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_maet_t (p integer, v integer) USING ducklake;
CALL ducklake.set_partition('upstream_maet_t'::regclass, 'p');
INSERT INTO upstream_maet_t VALUES (1, 1);
INSERT INTO upstream_maet_t VALUES (1, 2);
CREATE TABLE upstream_maet_empty (x text) USING ducklake;
-- deleting the rows of its only file drops the file
CREATE TABLE upstream_maet_emptied (x text) USING ducklake;
INSERT INTO upstream_maet_emptied VALUES ('a');
DELETE FROM upstream_maet_emptied;
SELECT r['table_name'] AS table_name, r['files_processed'] AS files_processed, r['files_created'] AS files_created
FROM ducklake.merge_adjacent_files() AS r WHERE r['table_name']::text LIKE 'upstream_maet%';
SELECT p, v FROM upstream_maet_t ORDER BY v;
-- a table with a delete file is rewritten by a call for the whole catalog
DELETE FROM upstream_maet_t WHERE v = 1;
SELECT * FROM ducklake.query($$
    SELECT table_name, files_processed FROM ducklake_rewrite_data_files('pgducklake', delete_threshold => 0)
    WHERE table_name LIKE 'upstream_maet%'
$$);
SELECT p, v FROM upstream_maet_t;
-- the options are checked also when no table has live data files
DROP TABLE upstream_maet_t;
SELECT * FROM ducklake.query($$ SELECT * FROM ducklake_rewrite_data_files('pgducklake', delete_threshold => -1) $$);
DROP TABLE upstream_maet_empty, upstream_maet_emptied;
