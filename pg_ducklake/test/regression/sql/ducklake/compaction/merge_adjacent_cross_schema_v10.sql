-- Upstream: test/sql/compaction/merge_adjacent_cross_schema_v10.test
-- Upstream pins DUCKLAKE_VERSION '1.0', where files are not merged across schema versions. pg_ducklake cannot
-- create a 1.0 catalog here, so this asserts the 1.1 side of the gate: the files are merged.
CALL ducklake.set_option('data_inlining_row_limit', 0);
SELECT value FROM ducklake.ducklake_metadata WHERE key = 'version';
CREATE TABLE upstream_macsv_t (a integer) USING ducklake;
INSERT INTO upstream_macsv_t VALUES (1);
ALTER TABLE upstream_macsv_t ADD COLUMN c text;
INSERT INTO upstream_macsv_t VALUES (2, 'two');
SELECT * FROM ducklake.merge_adjacent_files('upstream_macsv_t'::regclass);
SELECT count(*) FROM ducklake.list_files('upstream_macsv_t'::regclass);
SELECT * FROM upstream_macsv_t ORDER BY a;
DROP TABLE upstream_macsv_t;
