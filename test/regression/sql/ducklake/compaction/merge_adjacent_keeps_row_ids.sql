-- Upstream: test/sql/compaction/merge_adjacent_keeps_row_ids.test
-- merge_adjacent_files and CHECKPOINT keep the rowids of sorted rows and of rows written by an UPDATE.
CALL ducklake.set_option('data_inlining_row_limit', 0);
-- a sort reorders the rows of adjacent files
CREATE TABLE upstream_makri_s (id integer) USING ducklake;
CALL ducklake.set_sort('upstream_makri_s'::regclass, 'id');
INSERT INTO upstream_makri_s VALUES (1);
SELECT max(snapshot_id) AS s1 FROM ducklake.ducklake_snapshot \gset
INSERT INTO upstream_makri_s VALUES (0);
SELECT * FROM ducklake.merge_adjacent_files('upstream_makri_s'::regclass);
SELECT ducklake.rowid(), id FROM upstream_makri_s ORDER BY id;
SELECT format('SELECT rowid, id FROM pgducklake.public.upstream_makri_s AT (VERSION => %s)', :s1) AS q \gset
SELECT * FROM ducklake.query(:'q');
SELECT r['snapshot_id']::bigint - :s1 AS snapshot_offset, r['rowid'] AS rowid, r['id'] AS id
FROM ducklake.table_changes('upstream_makri_s'::regclass, :s1::bigint, :s1::bigint + 1) AS r ORDER BY 1;
-- an UPDATE writes its rows with their rowids, not at its row_id_start
CREATE TABLE upstream_makri_u (id integer, v integer) USING ducklake;
INSERT INTO upstream_makri_u VALUES (1, NULL);
UPDATE upstream_makri_u SET v = 10 WHERE id = 1;
SELECT max(snapshot_id) AS u1 FROM ducklake.ducklake_snapshot \gset
INSERT INTO upstream_makri_u VALUES (2, NULL);
SELECT * FROM ducklake.merge_adjacent_files('upstream_makri_u'::regclass);
SELECT ducklake.rowid(), id, v FROM upstream_makri_u ORDER BY id;
SELECT format('SELECT rowid, id, v FROM pgducklake.public.upstream_makri_u AT (VERSION => %s)', :u1) AS q \gset
SELECT * FROM ducklake.query(:'q');
SELECT r['rowid'] AS rowid, r['change_type'] AS change_type, r['v'] AS v
FROM ducklake.table_changes('upstream_makri_u'::regclass, :u1::bigint, :u1::bigint) AS r ORDER BY 1, 2;
-- merging the merged file again keeps them
INSERT INTO upstream_makri_u VALUES (3, NULL);
SELECT * FROM ducklake.merge_adjacent_files('upstream_makri_u'::regclass);
SELECT ducklake.rowid(), id FROM upstream_makri_u ORDER BY id;
-- CHECKPOINT runs the same merge
CREATE TABLE upstream_makri_c (id integer) USING ducklake;
CALL ducklake.set_sort('upstream_makri_c'::regclass, 'id');
INSERT INTO upstream_makri_c VALUES (1);
INSERT INTO upstream_makri_c VALUES (0);
SELECT ducklake.raw_query('CHECKPOINT pgducklake');
SELECT count(*) FROM ducklake.list_files('upstream_makri_c'::regclass);
SELECT ducklake.rowid(), id FROM upstream_makri_c ORDER BY id;
DROP TABLE upstream_makri_s, upstream_makri_u, upstream_makri_c;
