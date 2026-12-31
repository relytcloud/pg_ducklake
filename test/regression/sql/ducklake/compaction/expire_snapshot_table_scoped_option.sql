-- Upstream: test/sql/compaction/expire_snapshot_table_scoped_option.test
-- expire_older_than / delete_older_than can only be set globally, not per schema/table.
CREATE SCHEMA upstream_estso;
CREATE TABLE upstream_estso.test (i integer) USING ducklake;
INSERT INTO upstream_estso.test SELECT i FROM generate_series(0, 9) AS g(i);
CALL ducklake.set_option('expire_older_than', '1 millisecond', 'upstream_estso.test'::regclass);
CALL ducklake.set_option('expire_older_than', '1 millisecond', 'upstream_estso'::regnamespace);
CALL ducklake.set_option('delete_older_than', '1 millisecond', 'upstream_estso.test'::regclass);
CALL ducklake.set_option('expire_older_than', '1 millisecond');
SELECT * FROM ducklake.query($$ SELECT count(*) >= 2 AS expirable FROM ducklake_expire_snapshots('pgducklake', dry_run => true) $$);
SELECT option_name, value, scope FROM ducklake.options() WHERE option_name IN ('expire_older_than', 'delete_older_than') ORDER BY 1;
DELETE FROM ducklake.ducklake_metadata WHERE key = 'expire_older_than' AND scope IS NULL;
SELECT count(*) FROM ducklake.options() WHERE option_name IN ('expire_older_than', 'delete_older_than');
DROP TABLE upstream_estso.test;
DROP SCHEMA upstream_estso;
