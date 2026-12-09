-- Upstream: test/sql/transaction/drop_altered_table_local_changes.test
-- Dropping a table altered in the same transaction discards its delete files and compactions.
CALL ducklake.set_option('data_inlining_row_limit', 0);
SELECT value AS data_path FROM ducklake.options() WHERE option_name = 'data_path' \gset
SELECT format('SELECT count(*) AS files, count(*) FILTER (WHERE file LIKE ''%%-delete.%%'') AS delete_files FROM glob(%L)',
              :'data_path' || 'public/upstream_drop_altered_deleted/*') AS deleted_glob,
       format('SELECT count(*) AS files FROM glob(%L)',
              :'data_path' || 'public/upstream_drop_altered_compacted/*') AS compacted_glob \gset

CREATE TABLE upstream_drop_altered_deleted (i integer) USING ducklake;
INSERT INTO upstream_drop_altered_deleted SELECT g FROM generate_series(0, 99) AS g;
INSERT INTO upstream_drop_altered_deleted SELECT g FROM generate_series(100, 199) AS g;
BEGIN;
DELETE FROM upstream_drop_altered_deleted WHERE i < 50;
SELECT * FROM ducklake.query(:'deleted_glob');
COMMENT ON TABLE upstream_drop_altered_deleted IS 'altered';
DROP TABLE upstream_drop_altered_deleted;
COMMIT;
SELECT to_regclass('upstream_drop_altered_deleted') IS NULL AS dropped;
-- the delete file written in the transaction is removed, the committed data files are kept
SELECT * FROM ducklake.query(:'deleted_glob');

CREATE TABLE upstream_drop_altered_compacted (i integer) USING ducklake;
INSERT INTO upstream_drop_altered_compacted SELECT g FROM generate_series(0, 99) AS g;
INSERT INTO upstream_drop_altered_compacted SELECT g FROM generate_series(100, 199) AS g;
BEGIN;
SELECT count(*) AS merged FROM ducklake.merge_adjacent_files('upstream_drop_altered_compacted'::regclass);
SELECT * FROM ducklake.query(:'compacted_glob');
COMMENT ON TABLE upstream_drop_altered_compacted IS 'altered';
-- the compaction is discarded with the table, so the transaction only has schema changes
DROP TABLE upstream_drop_altered_compacted;
COMMIT;
SELECT to_regclass('upstream_drop_altered_compacted') IS NULL AS dropped;
SELECT * FROM ducklake.query(:'compacted_glob');
