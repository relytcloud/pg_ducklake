-- Upstream: test/sql/compaction/merge_adjacent_cross_schema.test
-- merge_adjacent_files merges files across a schema_version boundary when columns were only added.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_macs_t USING ducklake AS SELECT i AS id FROM generate_series(0, 4) AS g(i);
SELECT max(snapshot_id) AS v_after_create FROM ducklake.ducklake_snapshot \gset
INSERT INTO upstream_macs_t VALUES (5), (6);
SELECT max(snapshot_id) AS v_before_alter FROM ducklake.ducklake_snapshot \gset
ALTER TABLE upstream_macs_t ADD COLUMN label text;
INSERT INTO upstream_macs_t VALUES (7, 'seven'), (8, 'eight');
-- three files spanning two schema versions
SELECT count(*) FROM ducklake.list_files('upstream_macs_t'::regclass);
SELECT * FROM ducklake.merge_adjacent_files('upstream_macs_t'::regclass);
SELECT ducklake.raw_query($$ CALL ducklake_cleanup_old_files('pgducklake', cleanup_all => true) $$);
SELECT count(*) FROM ducklake.list_files('upstream_macs_t'::regclass);
-- old rows read NULL for the new column, new rows keep their values
SELECT id, label FROM upstream_macs_t ORDER BY id;
-- time travel keeps working over the merged file after the original files are cleaned up
SELECT r['id']::integer AS id FROM ducklake.time_travel('upstream_macs_t'::regclass, :v_before_alter) r ORDER BY 1;
SELECT r['id']::integer AS id FROM ducklake.time_travel('upstream_macs_t'::regclass, :v_after_create) r ORDER BY 1;
-- the new column cannot be referenced at a snapshot where it did not exist yet
\set VERBOSITY sqlstate
SELECT r['label'] FROM ducklake.time_travel('upstream_macs_t'::regclass, :v_before_alter) r;
SELECT :'LAST_ERROR_MESSAGE' ~ 'abel' AS names_the_column;
\set VERBOSITY default

-- an added column with a DEFAULT: old rows read the default after the merge, not NULL
CREATE TABLE upstream_macs_default USING ducklake AS SELECT i AS id FROM generate_series(0, 2) AS g(i);
INSERT INTO upstream_macs_default VALUES (3), (4);
ALTER TABLE upstream_macs_default ADD COLUMN status text DEFAULT 'unknown';
INSERT INTO upstream_macs_default VALUES (5, 'ok'), (6, 'ok');
SELECT * FROM ducklake.merge_adjacent_files('upstream_macs_default'::regclass);
SELECT ducklake.raw_query($$ CALL ducklake_cleanup_old_files('pgducklake', cleanup_all => true) $$);
SELECT id, status FROM upstream_macs_default ORDER BY id;

-- merging an already merged cross-schema file again keeps the added column
CREATE TABLE upstream_macs_again USING ducklake AS SELECT i AS id FROM generate_series(0, 4) AS g(i);
INSERT INTO upstream_macs_again VALUES (5), (6);
ALTER TABLE upstream_macs_again ADD COLUMN label text;
INSERT INTO upstream_macs_again VALUES (7, 'seven'), (8, 'eight');
SELECT * FROM ducklake.merge_adjacent_files('upstream_macs_again'::regclass);
SELECT ducklake.raw_query($$ CALL ducklake_cleanup_old_files('pgducklake', cleanup_all => true) $$);
INSERT INTO upstream_macs_again VALUES (9, 'nine');
INSERT INTO upstream_macs_again VALUES (10, 'ten');
SELECT * FROM ducklake.merge_adjacent_files('upstream_macs_again'::regclass);
SELECT ducklake.raw_query($$ CALL ducklake_cleanup_old_files('pgducklake', cleanup_all => true) $$);
SELECT count(*) FROM ducklake.list_files('upstream_macs_again'::regclass);
SELECT id, label FROM upstream_macs_again ORDER BY id;
DROP TABLE upstream_macs_t, upstream_macs_default, upstream_macs_again;
