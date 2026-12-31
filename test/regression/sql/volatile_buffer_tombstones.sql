-- Volatile buffer tombstones: one bitmap of deleted row positions per data file

CREATE TABLE vt (id int, val text) USING ducklake WITH (ducklake.volatile_buffer = true);
SELECT 'ducklake.volatile_delete_' || 'vt'::regclass::oid || '_0' AS vt_delete_0,
       'ducklake.volatile_delete_' || 'vt'::regclass::oid || '_1' AS vt_delete_1 \gset
CREATE VIEW vt_tombstones AS
SELECT 0 AS slot, * FROM :vt_delete_0 UNION ALL SELECT 1, * FROM :vt_delete_1;
CREATE VIEW vt_files AS
SELECT (SELECT count(*) FROM ducklake.ducklake_data_file f WHERE f.table_id = t.table_id AND f.end_snapshot IS NULL)
           AS data_files,
       (SELECT count(*) FROM ducklake.ducklake_delete_file d WHERE d.table_id = t.table_id AND d.end_snapshot IS NULL)
           AS delete_files,
       (SELECT coalesce(sum(delete_count), 0) FROM ducklake.ducklake_delete_file d
        WHERE d.table_id = t.table_id AND d.end_snapshot IS NULL) AS deleted_rows
FROM ducklake.ducklake_table t WHERE t.table_name = 'vt' AND t.end_snapshot IS NULL;

-- Two data files
INSERT INTO vt SELECT g, 'a' || g FROM generate_series(1, 10) g;
CALL ducklake.flush_volatile_buffer('vt');
INSERT INTO vt SELECT g, 'b' || g FROM generate_series(11, 20) g;
CALL ducklake.flush_volatile_buffer('vt');
SELECT * FROM vt_files;

-- A DELETE adds one row per data file; a later one is merged into it
DELETE FROM vt WHERE id IN (2, 12);
SELECT slot, row_count FROM vt_tombstones ORDER BY data_file_id;
DELETE FROM vt WHERE id IN (3, 4);
SELECT slot, row_count FROM vt_tombstones ORDER BY data_file_id;
-- Not answered from DuckLake's statistics, which do not know of the tombstones
SELECT count(*), min(id), max(id) FROM vt;
-- A join that matches a row twice deletes it once
DELETE FROM vt USING (VALUES (5), (5)) s(id) WHERE vt.id = s.id;
SELECT sum(row_count) FROM vt_tombstones;

-- The merge function
SELECT ducklake._merge_roaring_bitmap(positions, positions, true) FROM vt_tombstones LIMIT 1;
SELECT bool_and(ducklake._merge_roaring_bitmap(positions, positions, false) = positions) AS same FROM vt_tombstones;
SELECT bool_and(ducklake._merge_roaring_bitmap(positions, ''::bytea, true) = positions) AS same FROM vt_tombstones;
SELECT ducklake._merge_roaring_bitmap(NULL, ''::bytea, true) IS NULL AS strict;
SELECT ducklake._merge_roaring_bitmap('\x01'::bytea, ''::bytea, false);

-- Rollback and savepoint rollback of a delete
BEGIN;
DELETE FROM vt WHERE id = 6;
SELECT count(*) FROM vt WHERE id = 6;
ROLLBACK;
BEGIN;
SAVEPOINT s;
DELETE FROM vt WHERE id IN (6, 16);
ROLLBACK TO s;
DELETE FROM vt WHERE id = 17;
COMMIT;
SELECT id FROM vt WHERE id IN (6, 16, 17) ORDER BY id;
SELECT sum(row_count) FROM vt_tombstones;

-- UPDATE and MERGE tombstone the old row versions
UPDATE vt SET val = 'upd' WHERE id IN (7, 18);
MERGE INTO vt USING (VALUES (8, 'merged'), (19, NULL), (30, 'new')) s(id, val) ON vt.id = s.id
WHEN MATCHED AND s.val IS NULL THEN DELETE
WHEN MATCHED THEN UPDATE SET val = s.val
WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.val);
SELECT * FROM vt WHERE id IN (7, 8, 18, 19, 30) ORDER BY id;
SELECT sum(row_count) FROM vt_tombstones;

-- Time travel reads DuckLake alone
SELECT max(snapshot_id) AS snap FROM ducklake.ducklake_snapshot \gset
SELECT count(*) FROM ducklake.time_travel('vt', :snap);
SELECT count(*) FROM vt;

-- A flush turns the bitmaps into delete files and inlines nothing
CALL ducklake.flush_volatile_buffer('vt');
SELECT count(*) FROM vt_tombstones;
SELECT * FROM vt_files;
SELECT count(*), sum(id) FROM vt;

-- Tombstones in both slots: a generation that is frozen but not yet written
DELETE FROM vt WHERE id = 9;
UPDATE ducklake.volatile_buffer SET generation = generation + 1 WHERE relid = 'vt'::regclass;
DELETE FROM vt WHERE id IN (10, 20);
UPDATE vt SET val = 'upd2' WHERE id = 1;
SELECT count(DISTINCT slot) AS slots, sum(row_count) FROM vt_tombstones;
SELECT count(*), sum(id) FROM vt;
-- The flush merges them into the existing delete files
CALL ducklake.flush_volatile_buffer('vt');
SELECT count(*) FROM vt_tombstones;
SELECT * FROM vt_files;
SELECT count(*), sum(id) FROM vt;
SELECT id, val FROM vt WHERE id IN (1, 7, 8) ORDER BY id;
SELECT ducklake.rowid() IS NOT NULL AS flushed, count(*) FROM vt GROUP BY 1;

-- Other DuckLake readers see the same rows
SELECT max(snapshot_id) AS snap FROM ducklake.ducklake_snapshot \gset
SELECT count(*) FROM ducklake.time_travel('vt', :snap);

-- Enabling the buffer writes inlined rows and inlined deletes to files first
CREATE TABLE vt_inl (id int, val text) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'vt_inl'::regclass);
INSERT INTO vt_inl SELECT g, 'f' || g FROM generate_series(1, 100) g;
INSERT INTO vt_inl VALUES (101, 'inlined');
DELETE FROM vt_inl WHERE id = 50;
CREATE VIEW vt_inl_files AS
SELECT (SELECT count(*) FROM ducklake.ducklake_data_file f WHERE f.table_id = t.table_id AND f.end_snapshot IS NULL)
           AS data_files,
       (SELECT count(*) FROM ducklake.ducklake_delete_file d WHERE d.table_id = t.table_id AND d.end_snapshot IS NULL)
           AS delete_files
FROM ducklake.ducklake_table t WHERE t.table_name = 'vt_inl' AND t.end_snapshot IS NULL;
SELECT * FROM vt_inl_files;
ALTER TABLE vt_inl SET (ducklake.volatile_buffer = true);
SELECT * FROM vt_inl_files;
DELETE FROM vt_inl WHERE id IN (1, 101);
UPDATE vt_inl SET val = 'upd' WHERE id = 51;
SELECT count(*), sum(id) FROM vt_inl;
CALL ducklake.flush_volatile_buffer('vt_inl');
SELECT count(*), sum(id) FROM vt_inl;
SELECT * FROM vt_inl_files;

-- The virtual columns that name a row must not be shadowed
CREATE TABLE vt_shadow (id int, file_row_number int) USING ducklake WITH (ducklake.volatile_buffer = true);
INSERT INTO vt_shadow VALUES (1, 1);
DELETE FROM vt_shadow WHERE id = 1;
SELECT * FROM vt_shadow;

DROP VIEW vt_tombstones, vt_files, vt_inl_files;
DROP TABLE vt, vt_inl, vt_shadow;
