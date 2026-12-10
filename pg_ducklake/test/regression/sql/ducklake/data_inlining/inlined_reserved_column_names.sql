-- Upstream: test/sql/data_inlining/inlined_reserved_column_names.test
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_inl_reserved (
  id integer, "current_date" text, "session_user" text, "localtime" integer, "MixedCase" integer
) USING ducklake;
INSERT INTO upstream_inl_reserved VALUES (1, 'a', 'b', 2, 3);
ALTER TABLE upstream_inl_reserved ADD COLUMN "system_user" text;
ALTER TABLE upstream_inl_reserved RENAME COLUMN id TO "current_user";
INSERT INTO upstream_inl_reserved VALUES (4, 'c', 'd', 5, 6, 'e');
SELECT "current_user", "current_date", "session_user", "localtime", "MixedCase", "system_user"
FROM upstream_inl_reserved ORDER BY 1;
SELECT count(*) AS data_files FROM ducklake.list_files('upstream_inl_reserved'::regclass);
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_inl_reserved'::regclass) AS r;
SELECT count(*), sum("MixedCase") FROM upstream_inl_reserved;
DROP TABLE upstream_inl_reserved;
CALL ducklake.set_option('data_inlining_row_limit', 0);
