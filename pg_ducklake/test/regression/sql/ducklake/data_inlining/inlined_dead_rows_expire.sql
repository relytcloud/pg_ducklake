-- Upstream: test/sql/data_inlining/inlined_dead_rows_expire.test
CALL ducklake.set_option('data_inlining_row_limit', 100);
CREATE TABLE upstream_dead_rows (i integer) USING ducklake;
INSERT INTO upstream_dead_rows VALUES (1), (2), (3);
DELETE FROM upstream_dead_rows WHERE i = 2;
SELECT d.table_name AS inl_name, format('ducklake.%I', d.table_name) AS inl
FROM ducklake.ducklake_inlined_data_tables d JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_dead_rows' AND t.end_snapshot IS NULL \gset
-- an older snapshot can still read the deleted row
SELECT count(*) FROM :inl;
SELECT ducklake.raw_query($$ CALL ducklake_expire_snapshots('pgducklake', older_than => now()) $$);
SELECT ducklake.raw_query($$ CALL ducklake_cleanup_old_files('pgducklake', cleanup_all => true) $$);
-- no snapshot can see it anymore
SELECT count(*) FROM :inl;
SELECT * FROM upstream_dead_rows ORDER BY i;
-- repeated insert/delete cycles do not accumulate
INSERT INTO upstream_dead_rows VALUES (4);
DELETE FROM upstream_dead_rows WHERE i = 4;
INSERT INTO upstream_dead_rows VALUES (5);
DELETE FROM upstream_dead_rows WHERE i = 5;
SELECT ducklake.raw_query($$ CALL ducklake_expire_snapshots('pgducklake', older_than => now()) $$);
SELECT count(*) FROM :inl;
SELECT * FROM upstream_dead_rows ORDER BY i;
-- the live inlined table is kept, the next insert reuses it
SELECT count(*) FROM ducklake.ducklake_inlined_data_tables WHERE table_name = :'inl_name';
INSERT INTO upstream_dead_rows VALUES (6);
SELECT * FROM upstream_dead_rows ORDER BY i;
DROP TABLE upstream_dead_rows;
CALL ducklake.set_option('data_inlining_row_limit', 0);
