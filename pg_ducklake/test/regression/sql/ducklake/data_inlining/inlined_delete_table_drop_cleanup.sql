-- Upstream: test/sql/data_inlining/inlined_delete_table_drop_cleanup.test
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_inl_del_drop USING ducklake AS SELECT i FROM generate_series(0, 99) AS g(i);
DELETE FROM upstream_inl_del_drop WHERE i IN (3, 5, 7);
INSERT INTO upstream_inl_del_drop VALUES (200), (201);
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_inl_del_drop' AND end_snapshot IS NULL \gset
SELECT count(*) AS inlined_data_tables FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'ducklake' AND c.relname LIKE format('ducklake\_inlined\_data\_%s\_%%', :tid);
SELECT count(*) AS inlined_delete_tables FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'ducklake' AND c.relname = format('ducklake_inlined_delete_%s', :tid);
DROP TABLE upstream_inl_del_drop;
SELECT ducklake.raw_query($$ CALL ducklake_expire_snapshots('pgducklake', older_than => now()) $$);
SELECT ducklake.raw_query($$ CALL ducklake_cleanup_old_files('pgducklake', cleanup_all => true) $$);
SELECT ducklake.raw_query($$ CALL ducklake_delete_orphaned_files('pgducklake', older_than => now()) $$);
-- the inlined data table of the dropped table is reclaimed
SELECT count(*) AS inlined_data_tables FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'ducklake' AND c.relname LIKE format('ducklake\_inlined\_data\_%s\_%%', :tid);
SELECT count(*) AS registered FROM ducklake.ducklake_inlined_data_tables WHERE table_id = :tid;
-- the inlined delete table must be reclaimed as well
SELECT count(*) AS inlined_delete_tables FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'ducklake' AND c.relname = format('ducklake_inlined_delete_%s', :tid);
CALL ducklake.set_option('data_inlining_row_limit', 0);
