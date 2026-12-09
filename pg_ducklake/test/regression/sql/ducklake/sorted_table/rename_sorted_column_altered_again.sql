-- Upstream: test/sql/sorted_table/rename_sorted_column_altered_again.test
CALL ducklake.set_option('data_inlining_row_limit', 0);

-- the rename is followed by another change of the same column
CREATE TABLE upstream_rename_sort_again_t (a integer) USING ducklake;
CALL ducklake.set_sort('upstream_rename_sort_again_t'::regclass, 'a');
BEGIN;
ALTER TABLE upstream_rename_sort_again_t RENAME COLUMN a TO b;
ALTER TABLE upstream_rename_sort_again_t ALTER COLUMN b SET DEFAULT 0;
COMMIT;
INSERT INTO upstream_rename_sort_again_t VALUES (2), (1);
SELECT expression FROM ducklake.get_sort('upstream_rename_sort_again_t'::regclass);
SELECT b FROM upstream_rename_sort_again_t ORDER BY ducklake.file_row_number();

-- an identical sort order set after both changes
CREATE TABLE upstream_rename_sort_again_s (a integer) USING ducklake;
CALL ducklake.set_sort('upstream_rename_sort_again_s'::regclass, 'a');
BEGIN;
ALTER TABLE upstream_rename_sort_again_s RENAME COLUMN a TO b;
ALTER TABLE upstream_rename_sort_again_s ALTER COLUMN b SET DEFAULT 0;
CALL ducklake.set_sort('upstream_rename_sort_again_s'::regclass, 'b');
COMMIT;
INSERT INTO upstream_rename_sort_again_s VALUES (2), (1);
SELECT expression FROM ducklake.get_sort('upstream_rename_sort_again_s'::regclass);
SELECT b FROM upstream_rename_sort_again_s ORDER BY ducklake.file_row_number();

-- a table created in the same transaction
BEGIN;
CREATE TABLE upstream_rename_sort_again_c (a integer) USING ducklake;
CALL ducklake.set_sort('upstream_rename_sort_again_c'::regclass, 'a');
ALTER TABLE upstream_rename_sort_again_c RENAME COLUMN a TO b;
ALTER TABLE upstream_rename_sort_again_c ALTER COLUMN b SET DEFAULT 0;
COMMIT;
INSERT INTO upstream_rename_sort_again_c VALUES (2), (1);
SELECT expression FROM ducklake.get_sort('upstream_rename_sort_again_c'::regclass);
SELECT b FROM upstream_rename_sort_again_c ORDER BY ducklake.file_row_number();

DROP TABLE upstream_rename_sort_again_t, upstream_rename_sort_again_s, upstream_rename_sort_again_c;
