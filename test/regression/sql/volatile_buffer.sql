-- Volatile buffer: inserts and deletes land in PostgreSQL heap tables and
-- reach DuckLake only on flush.

CREATE TABLE vb (id int, val text) USING ducklake WITH (ducklake.volatile_buffer = true);
CALL ducklake.set_option('data_inlining_row_limit', 100, 'vb'::regclass);
CREATE TABLE vb_src (id int, val text) USING ducklake;
INSERT INTO vb_src VALUES (10, 'ten'), (11, 'eleven');
SELECT 'ducklake.volatile_data_' || 'vb'::regclass::oid || '_0' AS vb_data_0,
       'ducklake.volatile_data_' || 'vb'::regclass::oid || '_1' AS vb_data_1,
       'ducklake.volatile_delete_' || 'vb'::regclass::oid || '_0' AS vb_delete_0,
       'ducklake.volatile_delete_' || 'vb'::regclass::oid || '_1' AS vb_delete_1 \gset

-- EXPLAIN with the buffer tables' OIDs masked
CREATE FUNCTION vb_explain(query text) RETURNS SETOF text LANGUAGE plpgsql AS $$
DECLARE
    line text;
BEGIN
    FOR line IN EXECUTE 'EXPLAIN (COSTS OFF) ' || query LOOP
        RETURN NEXT regexp_replace(line, '(volatile_(data|delete)_)\d{5}', '\1NNNNN', 'g');
    END LOOP;
END
$$;

-- An INSERT is a PostgreSQL insert into the buffer; DuckDB only runs a DuckLake source
SELECT vb_explain('INSERT INTO vb VALUES (1, ''one'')');
SELECT vb_explain('INSERT INTO vb SELECT * FROM vb_src');

-- Buffered inserts: VALUES, SELECT from a DuckLake table, COPY
INSERT INTO vb VALUES (1, 'one'), (2, 'two'), (3, 'three');
INSERT INTO vb SELECT * FROM vb_src;
INSERT INTO vb (id) VALUES (4);
COPY vb FROM STDIN;
20	twenty
21	twenty-one
\.
SELECT * FROM vb ORDER BY id;
SELECT count(*) FROM vb WHERE id >= 10;
-- A read is the data files plus the buffer
SELECT vb_explain('SELECT * FROM vb WHERE id >= 10');

-- Nothing reached DuckLake yet
SELECT count(*) AS data_files FROM ducklake.ducklake_data_file f
JOIN ducklake.ducklake_table t USING (table_id) WHERE t.table_name = 'vb';
SELECT (SELECT count(*) FROM :vb_data_0) + (SELECT count(*) FROM :vb_data_1) AS buffered;

-- Deleting buffered rows
DELETE FROM vb WHERE id = 4;
DELETE FROM vb WHERE id IN (SELECT id FROM vb_src WHERE id = 11);
SELECT * FROM vb ORDER BY id;

-- A flush writes a data file even when it is smaller than
-- data_inlining_row_limit: the buffer is emptied and rows get row ids
CALL ducklake.flush_volatile_buffer('vb');
-- Writes now go to the next generation; the flushed one is truncated
SELECT generation FROM ducklake.volatile_buffer WHERE relid = 'vb'::regclass;
SELECT count(*) AS data_files FROM ducklake.ducklake_data_file f
JOIN ducklake.ducklake_table t USING (table_id) WHERE t.table_name = 'vb';
SELECT (SELECT count(*) FROM :vb_data_0) + (SELECT count(*) FROM :vb_data_1) AS buffered;
SELECT * FROM vb ORDER BY id;
SELECT ducklake.rowid() IS NOT NULL AS has_rowid, id FROM vb ORDER BY id;

-- Deleting flushed rows leaves one tombstone bitmap per data file and writes
-- no delete file
DELETE FROM vb WHERE id IN (1, 20);
PREPARE del(int) AS DELETE FROM vb WHERE id = $1;
EXECUTE del(2);
DELETE FROM vb USING vb_src s WHERE vb.id = s.id;
SELECT * FROM vb ORDER BY id;
SELECT count(*) AS files, sum(row_count) AS tombstones
FROM (SELECT * FROM :vb_delete_0 UNION ALL SELECT * FROM :vb_delete_1) t;
SELECT count(*) AS delete_files FROM ducklake.ducklake_delete_file d
JOIN ducklake.ducklake_table t USING (table_id) WHERE t.table_name = 'vb';

-- Mixed: buffered rows next to flushed and tombstoned rows
INSERT INTO vb VALUES (30, 'thirty'), (31, 'thirty-one');
DELETE FROM vb WHERE id IN (3, 30);
SELECT * FROM vb ORDER BY id;
SELECT v.id, s.val FROM vb v LEFT JOIN vb_src s ON s.id = v.id + 10 ORDER BY v.id;
SELECT a.id FROM vb a JOIN vb b ON a.id = b.id ORDER BY 1;
-- With tombstones, a read is the data files minus tombstoned rows plus the buffer
SELECT vb_explain('SELECT * FROM vb WHERE id >= 10');

-- A DELETE that reads only its target is split: PostgreSQL deletes the
-- buffered rows and DuckDB scans only the data files
SELECT vb_explain('DELETE FROM vb WHERE id = 1');
-- Otherwise DuckDB finds the buffered victims too
SELECT vb_explain('DELETE FROM vb USING vb_src s WHERE vb.id = s.id');
SELECT line FROM vb_explain('DELETE FROM vb WHERE id IN (SELECT id FROM vb)') line WHERE line LIKE '%Buffered Rows:%';
SELECT line FROM vb_explain('DELETE FROM vb WHERE ducklake.rowid() = 0') line WHERE line LIKE '%Buffered Rows:%';
EXPLAIN ANALYZE DELETE FROM vb WHERE id = 21;

-- Rollback discards buffered changes
BEGIN;
INSERT INTO vb VALUES (40, 'forty');
DELETE FROM vb WHERE id = 21;
SELECT * FROM vb ORDER BY id;
ROLLBACK;
SELECT * FROM vb ORDER BY id;

-- Flush writes the tombstones as a delete file and the buffered rows as a data file
CALL ducklake.flush_volatile_buffer('vb');
SELECT * FROM vb ORDER BY id;
SELECT (SELECT count(*) FROM :vb_delete_0) + (SELECT count(*) FROM :vb_delete_1) AS tombstones;
SELECT (SELECT count(*) FROM :vb_data_0) + (SELECT count(*) FROM :vb_data_1) AS buffered;
SELECT count(*) AS data_files FROM ducklake.ducklake_data_file f
JOIN ducklake.ducklake_table t USING (table_id) WHERE t.table_name = 'vb';
SELECT count(*) AS delete_files, sum(delete_count) AS deleted_rows FROM ducklake.ducklake_delete_file d
JOIN ducklake.ducklake_table t USING (table_id) WHERE t.table_name = 'vb';
-- Flushing an empty buffer is a no-op
CALL ducklake.flush_volatile_buffer('vb');
SELECT generation FROM ducklake.volatile_buffer WHERE relid = 'vb'::regclass;
SELECT * FROM vb ORDER BY id;

-- Unsupported statements
DELETE FROM vb WHERE id = 21 RETURNING id;
INSERT INTO vb VALUES (1, 'one') ON CONFLICT DO NOTHING;
CALL ducklake.flush_volatile_buffer('vb_src');
BEGIN;
CALL ducklake.flush_volatile_buffer('vb');
ROLLBACK;

-- TRUNCATE clears the buffer too
INSERT INTO vb VALUES (50, 'fifty');
TRUNCATE vb;
SELECT count(*) FROM vb;

-- CREATE TABLE AS
CREATE TABLE vb_ctas USING ducklake WITH (ducklake.volatile_buffer = true) AS SELECT * FROM vb_src;
INSERT INTO vb_ctas VALUES (12, 'twelve');
SELECT * FROM vb_ctas ORDER BY id;

DROP FUNCTION vb_explain;

-- Buffer tables go away with the table
DROP TABLE vb;
DROP TABLE vb_ctas;
SELECT count(*) FROM pg_class WHERE relname LIKE 'volatile\_d%' AND relkind = 'r';
SELECT count(*) FROM ducklake.volatile_buffer;
DROP TABLE vb_src;
