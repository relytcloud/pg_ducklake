-- Compaction of a table with a volatile buffer

CREATE TABLE vc (id int, val text) USING ducklake WITH (ducklake.volatile_buffer = true);
SELECT 'ducklake.volatile_delete_' || 'vc'::regclass::oid || '_0' AS vc_delete_0,
       'ducklake.volatile_delete_' || 'vc'::regclass::oid || '_1' AS vc_delete_1 \gset
CREATE VIEW vc_files AS
SELECT (SELECT count(*) FROM ducklake.ducklake_data_file f WHERE f.table_id = t.table_id AND f.end_snapshot IS NULL)
           AS data_files,
       (SELECT count(*) FROM ducklake.ducklake_delete_file d WHERE d.table_id = t.table_id AND d.end_snapshot IS NULL)
           AS delete_files
FROM ducklake.ducklake_table t WHERE t.table_name = 'vc' AND t.end_snapshot IS NULL;

INSERT INTO vc SELECT g, 'a' || g FROM generate_series(1, 10) g;
CALL ducklake.flush_volatile_buffer('vc');
INSERT INTO vc SELECT g, 'b' || g FROM generate_series(11, 20) g;
CALL ducklake.flush_volatile_buffer('vc');
INSERT INTO vc SELECT g, 'c' || g FROM generate_series(21, 30) g;
CALL ducklake.flush_volatile_buffer('vc');

-- A file with buffered deletes is left alone, in either slot
DELETE FROM vc WHERE id <= 10;
SELECT * FROM ducklake.merge_adjacent_files('vc'::regclass);
UPDATE ducklake.volatile_buffer SET generation = generation + 1 WHERE relid = 'vc'::regclass;
SELECT * FROM ducklake.merge_adjacent_files('vc'::regclass);
SELECT * FROM vc_files;
-- The locks leave no rows behind
SELECT (SELECT count(*) FROM :vc_delete_0) + (SELECT count(*) FROM :vc_delete_1) AS tombstone_rows;

-- It needs the latest committed state
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT * FROM ducklake.merge_adjacent_files('vc'::regclass);
ROLLBACK;

-- Once flushed, the deleted rows are rewritten away and the files merged
CALL ducklake.flush_volatile_buffer('vc');
SELECT * FROM vc_files;
SELECT * FROM ducklake.rewrite_data_files('vc'::regclass);
SELECT * FROM ducklake.merge_adjacent_files('vc'::regclass);
SELECT * FROM vc_files;
SELECT count(*), sum(id) FROM vc;
-- Rows of the merged file are deleted by their new positions
DELETE FROM vc WHERE id IN (11, 30);
SELECT row_count FROM :vc_delete_0 UNION ALL SELECT row_count FROM :vc_delete_1;
SELECT count(*), sum(id) FROM vc;

-- The maintenance worker flushes and compacts in transactions of its own
INSERT INTO vc SELECT g, 'd' || g FROM generate_series(31, 40) g;
CALL ducklake.flush_volatile_buffer('vc');
ALTER SYSTEM SET ducklake.maintenance_naptime = 1;
ALTER SYSTEM SET ducklake.maintenance_enabled = on;
SELECT pg_reload_conf();
DO $$
BEGIN
    FOR i IN 1..120 LOOP
        EXIT WHEN (SELECT data_files = 1 AND delete_files = 0 FROM vc_files);
        PERFORM pg_sleep(0.25);
    END LOOP;
END $$;
ALTER SYSTEM RESET ducklake.maintenance_enabled;
ALTER SYSTEM RESET ducklake.maintenance_naptime;
SELECT pg_reload_conf();
SELECT pg_sleep(2);
SELECT * FROM vc_files;
SELECT count(*), sum(id) FROM vc;

DROP VIEW vc_files;
DROP TABLE vc;
