-- Upstream: test/sql/compaction/merge_adjacent_cross_schema_isolation.test
-- merge_adjacent_files keeps files isolated across a schema change that is not column-add-only.
CALL ducklake.set_option('data_inlining_row_limit', 0);
-- RENAME COLUMN: only the two pre-rename files merge
CREATE TABLE upstream_macsi_rename USING ducklake AS SELECT i::bigint AS id FROM generate_series(0, 2) AS g(i);
INSERT INTO upstream_macsi_rename VALUES (3), (4);
ALTER TABLE upstream_macsi_rename RENAME COLUMN id TO ident;
INSERT INTO upstream_macsi_rename VALUES (5), (6);
SELECT * FROM ducklake.merge_adjacent_files('upstream_macsi_rename'::regclass);
SELECT count(*) FROM ducklake.list_files('upstream_macsi_rename'::regclass);
SELECT ident FROM upstream_macsi_rename ORDER BY ident;
-- DROP COLUMN: files written before the drop still carry the dropped column
CREATE TABLE upstream_macsi_drop USING ducklake AS SELECT i::bigint AS id, i::bigint AS extra FROM generate_series(0, 2) AS g(i);
INSERT INTO upstream_macsi_drop VALUES (3, 3), (4, 4);
ALTER TABLE upstream_macsi_drop DROP COLUMN extra;
INSERT INTO upstream_macsi_drop VALUES (5), (6);
SELECT * FROM ducklake.merge_adjacent_files('upstream_macsi_drop'::regclass);
SELECT count(*) FROM ducklake.list_files('upstream_macsi_drop'::regclass);
SELECT id FROM upstream_macsi_drop ORDER BY id;
-- ALTER COLUMN TYPE
CREATE TABLE upstream_macsi_type USING ducklake AS SELECT i AS id FROM generate_series(0, 2) AS g(i);
INSERT INTO upstream_macsi_type VALUES (3), (4);
ALTER TABLE upstream_macsi_type ALTER id TYPE bigint;
INSERT INTO upstream_macsi_type VALUES (5), (6);
SELECT * FROM ducklake.merge_adjacent_files('upstream_macsi_type'::regclass);
SELECT count(*) FROM ducklake.list_files('upstream_macsi_type'::regclass);
-- files written under different partition specs must not be merged together
CREATE TABLE upstream_macsi_part (id integer, part integer) USING ducklake;
CALL ducklake.set_partition('upstream_macsi_part'::regclass, 'part');
INSERT INTO upstream_macsi_part VALUES (1, 0), (2, 0);
INSERT INTO upstream_macsi_part VALUES (3, 0), (4, 0);
CALL ducklake.set_partition('upstream_macsi_part'::regclass, 'id');
INSERT INTO upstream_macsi_part VALUES (5, 0), (6, 0);
INSERT INTO upstream_macsi_part VALUES (7, 0), (8, 0);
SELECT * FROM ducklake.merge_adjacent_files('upstream_macsi_part'::regclass);
SELECT count(*) FROM upstream_macsi_part;
DROP TABLE upstream_macsi_rename, upstream_macsi_drop, upstream_macsi_type, upstream_macsi_part;
