-- Upstream: test/sql/sorted_table/insert_sorted_foreign_dialect.test
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_insert_sort_dialect (i integer) USING ducklake;
CALL ducklake.set_sort('upstream_insert_sort_dialect'::regclass, 'i DESC');
INSERT INTO upstream_insert_sort_dialect VALUES (1), (3), (2);
SELECT i FROM upstream_insert_sort_dialect ORDER BY ducklake.rowid();
-- another engine wrote the sort key in its own dialect
UPDATE ducklake.ducklake_sort_expression SET dialect = 'spark'
WHERE table_id = (SELECT table_id FROM ducklake.ducklake_table
                  WHERE table_name = 'upstream_insert_sort_dialect' AND end_snapshot IS NULL);
CALL ducklake.recycle_ddb();
INSERT INTO upstream_insert_sort_dialect VALUES (4), (6), (5);
SELECT i FROM upstream_insert_sort_dialect ORDER BY ducklake.rowid();
DROP TABLE upstream_insert_sort_dialect;
