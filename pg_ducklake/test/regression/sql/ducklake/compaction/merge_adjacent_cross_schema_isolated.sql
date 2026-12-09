-- Upstream: test/sql/compaction/merge_adjacent_cross_schema_isolated.test
-- A file merged across schema versions is grouped by the schema of its newest row.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_macsi_t (a integer, b integer) USING ducklake;
INSERT INTO upstream_macsi_t SELECT i, i FROM generate_series(0, 19999) AS g(i);
INSERT INTO upstream_macsi_t VALUES (-1, -1);
ALTER TABLE upstream_macsi_t ADD COLUMN c text;
INSERT INTO upstream_macsi_t VALUES (-2, -2, 'two');
-- only merge the two small files
SELECT ducklake.raw_query($$ CALL ducklake_merge_adjacent_files('pgducklake', 'upstream_macsi_t', schema => 'public', max_file_size => 10000) $$);
SELECT count(*) FROM ducklake.list_files('upstream_macsi_t'::regclass);
ALTER TABLE upstream_macsi_t DROP COLUMN b;
SELECT count(*) >= 0 AS merged FROM ducklake.merge_adjacent_files('upstream_macsi_t'::regclass);
SELECT * FROM upstream_macsi_t WHERE a < 0 ORDER BY a;
SELECT count(*) FROM upstream_macsi_t;
DROP TABLE upstream_macsi_t;
