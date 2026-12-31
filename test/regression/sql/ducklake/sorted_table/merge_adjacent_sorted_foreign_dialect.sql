-- Upstream: test/sql/sorted_table/merge_adjacent_sorted_foreign_dialect.test
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_merge_dialect_native (i integer) USING ducklake;
CREATE TABLE upstream_merge_dialect_foreign (i integer) USING ducklake;
CALL ducklake.set_sort('upstream_merge_dialect_native'::regclass, 'i DESC');
CALL ducklake.set_sort('upstream_merge_dialect_foreign'::regclass, 'i DESC');
INSERT INTO upstream_merge_dialect_native VALUES (2), (1);
INSERT INTO upstream_merge_dialect_native VALUES (3);
INSERT INTO upstream_merge_dialect_foreign VALUES (2), (1);
INSERT INTO upstream_merge_dialect_foreign VALUES (3);
-- another engine wrote the sort key of one table in its own dialect
UPDATE ducklake.ducklake_sort_expression SET dialect = 'spark'
WHERE table_id = (SELECT table_id FROM ducklake.ducklake_table
                  WHERE table_name = 'upstream_merge_dialect_foreign' AND end_snapshot IS NULL);
CALL ducklake.recycle_ddb();
SELECT r['table_name']::text AS table_name, r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.merge_adjacent_files() AS r WHERE r['table_name']::text LIKE 'upstream_merge_dialect_%' ORDER BY 1;
SELECT ducklake.raw_query($$ CALL ducklake_cleanup_old_files('pgducklake', cleanup_all => true) $$);
-- the merged file of the native table is sorted, the other one keeps the order of the source files
SELECT i FROM upstream_merge_dialect_native ORDER BY ducklake.file_row_number();
SELECT i FROM upstream_merge_dialect_foreign ORDER BY ducklake.file_row_number();
DROP TABLE upstream_merge_dialect_native, upstream_merge_dialect_foreign;
