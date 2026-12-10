-- Upstream: test/sql/data_inlining/inlining_reserved_column_names.test
CALL ducklake.set_option('data_inlining_row_limit', 10);
-- legacy reserved names are regular columns, even with inlining enabled
CREATE TABLE upstream_inline_reserved (row_id integer, begin_snapshot integer, end_snapshot integer) USING ducklake;
INSERT INTO upstream_inline_reserved VALUES (1, 10, 100), (2, 20, 200);
SELECT count(*) AS data_files FROM ducklake.list_files('upstream_inline_reserved'::regclass);
-- the metadata columns of the inlined table are prefixed
SELECT count(*) AS prefixed_columns
FROM information_schema.columns c
JOIN ducklake.ducklake_inlined_data_tables i ON c.table_name = i.table_name
JOIN ducklake.ducklake_table t ON t.table_id = i.table_id
WHERE c.table_schema = 'ducklake' AND t.table_name = 'upstream_inline_reserved'
  AND t.end_snapshot IS NULL
  AND c.column_name IN ('_ducklake_row_id', '_ducklake_begin_snapshot', '_ducklake_end_snapshot');
SELECT * FROM upstream_inline_reserved ORDER BY row_id;
SELECT * FROM ducklake.query($$
  SELECT rowid, row_id FROM pgducklake.public.upstream_inline_reserved ORDER BY rowid
$$);
UPDATE upstream_inline_reserved SET begin_snapshot = 11 WHERE row_id = 1;
DELETE FROM upstream_inline_reserved WHERE end_snapshot = 200;
SELECT * FROM upstream_inline_reserved;
ALTER TABLE upstream_inline_reserved ADD COLUMN extra integer;
ALTER TABLE upstream_inline_reserved RENAME COLUMN extra TO row_id2;
-- the _ducklake_ prefix is rejected with inlining enabled
CREATE TABLE upstream_inline_reserved_fail (_ducklake_row_id integer) USING ducklake;
ALTER TABLE upstream_inline_reserved ADD COLUMN _ducklake_thing integer;
ALTER TABLE upstream_inline_reserved RENAME COLUMN row_id2 TO "_DUCKLAKE_upper";
-- and also with inlining disabled
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_inline_reserved_fail (_ducklake_row_id integer) USING ducklake;
ALTER TABLE upstream_inline_reserved ADD COLUMN _ducklake_thing integer;
-- enabling inlining on a table with legacy reserved names is allowed
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_inline_reserved'::regclass);
INSERT INTO upstream_inline_reserved VALUES (5, 50, 500, 5000);
SELECT * FROM upstream_inline_reserved ORDER BY row_id;
SELECT count(*) AS data_files FROM ducklake.list_files('upstream_inline_reserved'::regclass);
DROP TABLE upstream_inline_reserved;
