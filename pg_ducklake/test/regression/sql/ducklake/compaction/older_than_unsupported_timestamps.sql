-- Upstream: test/sql/compaction/older_than_unsupported_timestamps.test
-- Maintenance functions reject an infinite or BC older_than, and an age that reaches back before year 1.
CREATE TABLE upstream_otut_t (i integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_otut_t'::regclass);
INSERT INTO upstream_otut_t VALUES (1);
INSERT INTO upstream_otut_t VALUES (2);
SELECT * FROM ducklake.query($$ SELECT * FROM ducklake_expire_snapshots('pgducklake', dry_run => true, older_than => 'infinity'::TIMESTAMPTZ) $$);
SELECT * FROM ducklake.query($$ SELECT * FROM ducklake_expire_snapshots('pgducklake', dry_run => true, older_than => '0001-01-01 (BC) 00:00:00+00'::TIMESTAMPTZ) $$);
SELECT * FROM ducklake.query($$ SELECT * FROM ducklake_cleanup_old_files('pgducklake', dry_run => true, older_than => 'infinity'::TIMESTAMPTZ) $$);
SELECT * FROM ducklake.query($$ SELECT * FROM ducklake_delete_orphaned_files('pgducklake', dry_run => true, older_than => '-infinity'::TIMESTAMPTZ) $$);
SELECT * FROM ducklake.query($$ SELECT * FROM ducklake_merge_adjacent_files('pgducklake', older_than => 'infinity'::TIMESTAMPTZ) $$);
SELECT * FROM ducklake.query($$ SELECT * FROM ducklake_merge_adjacent_files('pgducklake', newer_than => '-infinity'::TIMESTAMPTZ) $$);
CALL ducklake.set_option('expire_older_than', '3000 years');
CALL ducklake.set_option('delete_older_than', '3000 years');
SELECT count(*) FROM ducklake.options() WHERE option_name IN ('expire_older_than', 'delete_older_than');
SELECT ducklake.raw_query('CHECKPOINT pgducklake');
-- an age stored by an older DuckLake fails at the checkpoint
CALL ducklake.set_option('expire_older_than', '1 day');
CALL ducklake.set_option('delete_older_than', '1 day');
UPDATE ducklake.ducklake_metadata SET value = '3000 years' WHERE key IN ('expire_older_than', 'delete_older_than');
CALL ducklake.recycle_ddb();
SELECT ducklake.raw_query('CHECKPOINT pgducklake');
CALL ducklake.set_option('expire_older_than', '1 day');
SELECT ducklake.raw_query('CHECKPOINT pgducklake');
DELETE FROM ducklake.ducklake_metadata WHERE key IN ('expire_older_than', 'delete_older_than');
CALL ducklake.recycle_ddb();
SELECT count(*) FROM ducklake.options() WHERE option_name IN ('expire_older_than', 'delete_older_than');
SELECT count(*) FROM upstream_otut_t;
DROP TABLE upstream_otut_t;
