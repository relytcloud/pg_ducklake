-- Test ducklake.variant type support.

-- ============================================================
-- 1. Create ducklake table with variant column
-- ============================================================
CREATE TABLE variant_test (id int, v ducklake.variant) USING ducklake;

CALL ducklake.set_option('data_inlining_row_limit', 100, 'variant_test'::regclass);

-- ============================================================
-- 2. INSERT and SELECT variant data
-- ============================================================
INSERT INTO variant_test VALUES (1, 'hello'), (2, '42'), (3, 'true');

-- Complex objects: JSON, nested structs, arrays, maps
INSERT INTO variant_test VALUES
  (4, '{"name": "alice", "age": 30}'),
  (5, '[1, 2, 3]'),
  (6, '{"nested": {"a": [1, 2], "b": {"c": true}}}'),
  (7, '{"tags": ["x", "y"], "counts": [10, 20]}'),
  (8, NULL);

SELECT * FROM variant_test ORDER BY id;

-- Variant rows are inlined as Parquet Variant blobs in a bytea column
SELECT a.attname, format_type(a.atttypid, a.atttypmod)
FROM ducklake.ducklake_inlined_data_tables idt
JOIN ducklake.ducklake_table t ON idt.table_id = t.table_id
JOIN pg_attribute a ON a.attrelid = ('ducklake.' || idt.table_name)::regclass
WHERE t.table_name = 'variant_test' AND t.end_snapshot IS NULL AND a.attname IN ('id', 'v')
ORDER BY a.attnum;
SELECT count(*) AS data_files FROM ducklake.list_files('variant_test'::regclass);

-- ============================================================
-- 3. Variant field extraction with -> and ->> operators
-- ============================================================

-- -> extracts by key, returns variant (preserves JSON structure)
SELECT v -> 'name' FROM variant_test WHERE id = 4;
SELECT v -> 'age' FROM variant_test WHERE id = 4;

-- ->> extracts by key, returns text
SELECT v ->> 'name' FROM variant_test WHERE id = 4;
SELECT v ->> 'age' FROM variant_test WHERE id = 4;

-- Function call syntax (->> text)
SELECT ducklake.pg_variant_extract(v, 'name') FROM variant_test WHERE id = 4;

-- Missing key returns NULL
SELECT v -> 'nonexistent' FROM variant_test WHERE id = 4;
SELECT v ->> 'nonexistent' FROM variant_test WHERE id = 4;

-- NULL variant returns NULL
SELECT v -> 'key' FROM variant_test WHERE id = 8;
SELECT v ->> 'key' FROM variant_test WHERE id = 8;

-- ============================================================
-- 3b. Array index extraction with -> and ->> operators
-- ============================================================

-- -> extracts by index, returns variant
SELECT v -> 0 FROM variant_test WHERE id = 5;
SELECT v -> 1 FROM variant_test WHERE id = 5;
SELECT v -> 2 FROM variant_test WHERE id = 5;

-- ->> extracts by index, returns text
SELECT v ->> 0 FROM variant_test WHERE id = 5;
SELECT v ->> 1 FROM variant_test WHERE id = 5;

-- Out-of-bounds index returns NULL
SELECT v -> 99 FROM variant_test WHERE id = 5;
SELECT v ->> 99 FROM variant_test WHERE id = 5;

-- ============================================================
-- 3c. Chained extraction (-> returns variant, enabling chains)
-- ============================================================

-- Nested key extraction: v -> 'nested' -> 'a' (returns variant)
SELECT v -> 'nested' -> 'a' FROM variant_test WHERE id = 6;

-- Nested key then ->> for text: v -> 'nested' -> 'b' ->> 'c'
SELECT v -> 'nested' -> 'b' ->> 'c' FROM variant_test WHERE id = 6;

-- Key then index: v -> 'tags' -> 0
SELECT v -> 'tags' -> 0 FROM variant_test WHERE id = 7;
SELECT v -> 'tags' ->> 0 FROM variant_test WHERE id = 7;
SELECT v -> 'tags' ->> 1 FROM variant_test WHERE id = 7;

-- Key then index on counts array: v -> 'counts' ->> 0
SELECT v -> 'counts' ->> 0 FROM variant_test WHERE id = 7;
SELECT v -> 'counts' ->> 1 FROM variant_test WHERE id = 7;

-- ============================================================
-- 3d. Inlined variant rows: UPDATE, DELETE, COPY and flush
-- ============================================================
UPDATE variant_test SET v = '{"name": "bob"}' WHERE id = 4;
DELETE FROM variant_test WHERE id = 1;
SELECT id, v FROM variant_test WHERE id IN (1, 4) ORDER BY id;

-- The native COPY writer cannot encode variant values
COPY variant_test FROM STDIN;
\.

SELECT * FROM ducklake.flush_inlined_data('variant_test'::regclass);
SELECT count(*) AS data_files FROM ducklake.list_files('variant_test'::regclass);
SELECT * FROM variant_test ORDER BY id;

-- ============================================================
-- 4. Variant column on non-ducklake table must fail
-- ============================================================
CREATE TABLE variant_heap (v ducklake.variant);

-- ALTER TABLE ADD COLUMN must also fail
CREATE TABLE regular_heap (id int);
ALTER TABLE regular_heap ADD COLUMN v ducklake.variant;
DROP TABLE regular_heap;

-- ============================================================
-- 5. Metadata sync: variant column synced from DuckLake metadata
-- ============================================================
-- Get current metadata state
SELECT snapshot_id AS cur_snap, next_catalog_id AS cur_cat_id,
       next_file_id AS cur_file_id, schema_version AS cur_sv
FROM ducklake.ducklake_snapshot
ORDER BY snapshot_id DESC LIMIT 1 \gset

SELECT schema_id AS pub_sid
FROM ducklake.ducklake_schema
WHERE schema_name = 'public' AND end_snapshot IS NULL \gset

BEGIN;

INSERT INTO ducklake.ducklake_table
  (table_id, table_uuid, begin_snapshot, end_snapshot, schema_id,
   table_name, path, path_is_relative)
VALUES
  (:cur_cat_id, gen_random_uuid(), :cur_snap + 1, NULL,
   :pub_sid, 'ext_variant_table', NULL, true);

INSERT INTO ducklake.ducklake_column
  (column_id, begin_snapshot, end_snapshot, table_id, column_order,
   column_name, column_type, initial_default, default_value,
   nulls_allowed, parent_column)
VALUES
  (:cur_cat_id + 1, :cur_snap + 1, NULL, :cur_cat_id, 0,
   'id', 'int32', NULL, NULL, true, NULL),
  (:cur_cat_id + 2, :cur_snap + 1, NULL, :cur_cat_id, 1,
   'data', 'variant', NULL, NULL, true, NULL);

INSERT INTO ducklake.ducklake_snapshot
  (snapshot_id, snapshot_time, schema_version, next_catalog_id, next_file_id)
VALUES
  (:cur_snap + 1, now(), :cur_sv, :cur_cat_id + 3, :cur_file_id);

COMMIT;

-- Verify synced table has variant column
SELECT attname, format_type(atttypid, atttypmod)
FROM pg_attribute
WHERE attrelid = 'ext_variant_table'::regclass AND attnum > 0
ORDER BY attnum;

-- ============================================================
-- Cleanup
-- ============================================================
DROP TABLE variant_test;

-- Re-query current state for cleanup
SELECT snapshot_id AS cleanup_snap, next_catalog_id AS cleanup_cat_id,
       next_file_id AS cleanup_file_id, schema_version AS cleanup_sv
FROM ducklake.ducklake_snapshot
ORDER BY snapshot_id DESC LIMIT 1 \gset

BEGIN;

UPDATE ducklake.ducklake_table
SET end_snapshot = :cleanup_snap + 1
WHERE table_name = 'ext_variant_table' AND end_snapshot IS NULL;

UPDATE ducklake.ducklake_column
SET end_snapshot = :cleanup_snap + 1
WHERE table_id = :cur_cat_id AND end_snapshot IS NULL;

INSERT INTO ducklake.ducklake_snapshot
  (snapshot_id, snapshot_time, schema_version, next_catalog_id, next_file_id)
VALUES
  (:cleanup_snap + 1, now(), :cleanup_sv, :cleanup_cat_id, :cleanup_file_id);

COMMIT;

SELECT relname FROM pg_class WHERE relname = 'ext_variant_table';
