-- Upstream: test/sql/data_inlining/data_inlining_merge_insert_only.test
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_inline_merge_io (id integer, val text) USING ducklake;
MERGE INTO upstream_inline_merge_io AS tgt
USING (VALUES (2, 'merge-insert')) AS src(id, val)
    ON tgt.id = src.id
WHEN NOT MATCHED THEN INSERT (id, val) VALUES (src.id, src.val);
SELECT * FROM upstream_inline_merge_io ORDER BY id;
SELECT count(*) AS data_files FROM ducklake.list_files('upstream_inline_merge_io'::regclass);
SELECT DISTINCT ducklake.filename() LIKE 'ducklake_inlined_data%' AS inlined FROM upstream_inline_merge_io;
DROP TABLE upstream_inline_merge_io;
CALL ducklake.set_option('data_inlining_row_limit', 0);
