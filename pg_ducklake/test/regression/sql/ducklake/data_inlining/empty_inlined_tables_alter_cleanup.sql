-- Upstream: test/sql/data_inlining/empty_inlined_tables_alter_cleanup.test
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_empty_inl_alter (c0 integer) USING ducklake;
ALTER TABLE upstream_empty_inl_alter ADD COLUMN c1 integer;
ALTER TABLE upstream_empty_inl_alter ADD COLUMN c2 integer;
ALTER TABLE upstream_empty_inl_alter ADD COLUMN c3 integer;
ALTER TABLE upstream_empty_inl_alter ADD COLUMN c4 integer;
ALTER TABLE upstream_empty_inl_alter ADD COLUMN c5 integer;
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_empty_inl_alter' AND end_snapshot IS NULL \gset
SELECT count(*) AS registered_before FROM ducklake.ducklake_inlined_data_tables WHERE table_id = :tid;
SELECT count(*) AS flushed_tables FROM ducklake.flush_inlined_data('upstream_empty_inl_alter'::regclass);
SELECT ducklake.raw_query($$ CALL ducklake_expire_snapshots('pgducklake', older_than => now()) $$);
SELECT ducklake.raw_query($$ CALL ducklake_cleanup_old_files('pgducklake', cleanup_all => true) $$);
SELECT count(*) AS snapshots FROM ducklake.ducklake_snapshot;
-- only the inlined table for the current schema version may remain
SELECT count(*) AS registered FROM ducklake.ducklake_inlined_data_tables WHERE table_id = :tid;
SELECT count(*) AS physical FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'ducklake' AND c.relname LIKE format('ducklake\_inlined\_data\_%s\_%%', :tid);
INSERT INTO upstream_empty_inl_alter VALUES (1, 2, 3, 4, 5, 6);
SELECT c0, c1, c2, c3, c4, c5 FROM upstream_empty_inl_alter;
DROP TABLE upstream_empty_inl_alter;
CALL ducklake.set_option('data_inlining_row_limit', 0);
