-- Upstream: test/sql/list_files/list_files_without_footer_size.test
-- Data files without a footer size in the metadata are listed and read.

CREATE TABLE upstream_list_no_footer (i integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_list_no_footer'::regclass);
INSERT INTO upstream_list_no_footer VALUES (1), (2), (3);
UPDATE ducklake.ducklake_data_file SET footer_size = NULL
WHERE table_id = (SELECT table_id FROM ducklake.ducklake_table
                  WHERE table_name = 'upstream_list_no_footer' AND end_snapshot IS NULL);
SELECT r['data_file']::text IS NOT NULL AS has_file,
       r['data_file_size_bytes']::bigint > 0 AS has_size,
       r['data_file_footer_size']::bigint AS footer_size
FROM ducklake.list_files('upstream_list_no_footer'::regclass) AS r;
SELECT i FROM upstream_list_no_footer ORDER BY i;
DROP TABLE upstream_list_no_footer;
DELETE FROM ducklake.ducklake_metadata
WHERE key = 'data_inlining_row_limit' AND scope = 'table';
