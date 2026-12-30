-- Upstream: test/sql/compaction/merge_adjacent_cross_schema_rewrite.test
-- Rewriting a file merged across schema versions keeps its newer columns and the time travel of other tables.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_macsr_u (i integer) USING ducklake;
INSERT INTO upstream_macsr_u VALUES (42);
SELECT max(snapshot_id) AS v_u FROM ducklake.ducklake_snapshot \gset
CREATE TABLE upstream_macsr_t (a integer) USING ducklake;
INSERT INTO upstream_macsr_t VALUES (1), (3);
ALTER TABLE upstream_macsr_t ADD COLUMN c text;
INSERT INTO upstream_macsr_t VALUES (2, 'two');
DROP TABLE upstream_macsr_u;
INSERT INTO upstream_macsr_t VALUES (4, 'four');
SELECT * FROM ducklake.merge_adjacent_files('upstream_macsr_t'::regclass);
CALL ducklake.recycle_ddb();
DELETE FROM upstream_macsr_t WHERE a = 3;
SELECT ducklake.raw_query($$ CALL ducklake_rewrite_data_files('pgducklake', 'upstream_macsr_t', schema => 'public', delete_threshold => 0) $$);
SELECT * FROM upstream_macsr_t ORDER BY a;
SELECT * FROM ducklake.time_travel('public', 'upstream_macsr_u', :v_u);
DROP TABLE upstream_macsr_t;
