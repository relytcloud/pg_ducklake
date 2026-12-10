-- Upstream: test/sql/issues/issue_1054_added_column_stats.test
-- A column added to a table with statistics gets statistics that cover the older rows.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_1054_tbl (a integer) USING ducklake;
INSERT INTO upstream_1054_tbl VALUES (1), (2), (3);
ALTER TABLE upstream_1054_tbl ADD COLUMN b integer DEFAULT 42;
INSERT INTO upstream_1054_tbl VALUES (4, 10);
INSERT INTO upstream_1054_tbl VALUES (5, 100);
-- The older rows read the default, so it lies within the bounds.
SELECT s.contains_null, s.min_value, s.max_value
FROM ducklake.ducklake_table_column_stats s JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_1054_tbl' AND s.column_id = 2;
SELECT count(*) FILTER (WHERE b = 42), count(*) FILTER (WHERE b > 50) FROM upstream_1054_tbl;
SELECT count(*) FROM upstream_1054_tbl WHERE b = 42;

-- A column added without a default reads NULL in the older rows.
CREATE TABLE upstream_1054_t (a integer) USING ducklake;
INSERT INTO upstream_1054_t VALUES (1);
ALTER TABLE upstream_1054_t ADD COLUMN b integer;
INSERT INTO upstream_1054_t VALUES (2, 10);
SELECT s.contains_null
FROM ducklake.ducklake_table_column_stats s JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_1054_t' AND s.column_id = 2;
SELECT (SELECT count(*) FROM upstream_1054_t WHERE b IS NULL) AS nulls,
       (SELECT count(*) FROM upstream_1054_t WHERE b = 10) AS tens;

-- Files written in the transaction before a column is added read its default.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_1054_f (a integer) USING ducklake;
BEGIN;
INSERT INTO upstream_1054_f SELECT g FROM generate_series(0, 2) AS g;
ALTER TABLE upstream_1054_f ADD COLUMN b integer DEFAULT 1000;
INSERT INTO upstream_1054_f VALUES (4, 10);
COMMIT;
SELECT count(*) FROM upstream_1054_f WHERE b > 500;

-- A column added without a default takes the bounds of a file and of the inlined rows after it.
CREATE TABLE upstream_1054_n (a integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 5, 'upstream_1054_n'::regclass);
INSERT INTO upstream_1054_n VALUES (1);
BEGIN;
ALTER TABLE upstream_1054_n ADD COLUMN b integer;
INSERT INTO upstream_1054_n SELECT g, g + 10 FROM generate_series(0, 10) AS g;
INSERT INTO upstream_1054_n VALUES (100, 1);
COMMIT;
SELECT s.contains_null, s.min_value, s.max_value
FROM ducklake.ducklake_table_column_stats s JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_1054_n' AND s.column_id = 2;
SELECT count(*) FROM upstream_1054_n WHERE b > 5;

-- A column added and renamed in one transaction starts from its default.
CREATE TABLE upstream_1054_r (a integer) USING ducklake;
INSERT INTO upstream_1054_r VALUES (1);
BEGIN;
ALTER TABLE upstream_1054_r ADD COLUMN b integer DEFAULT 5;
ALTER TABLE upstream_1054_r RENAME COLUMN b TO c;
COMMIT;
INSERT INTO upstream_1054_r VALUES (2, 50);
SELECT s.min_value, s.max_value
FROM ducklake.ducklake_table_column_stats s JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_1054_r' AND s.column_id = 2;
SELECT count(*) FROM upstream_1054_r WHERE c = 5;

-- Widening an added column keeps the default that the older rows read.
CREATE TABLE upstream_1054_w (a integer) USING ducklake;
INSERT INTO upstream_1054_w VALUES (1);
BEGIN;
ALTER TABLE upstream_1054_w ADD COLUMN b integer DEFAULT 1000;
ALTER TABLE upstream_1054_w ALTER b TYPE bigint;
INSERT INTO upstream_1054_w VALUES (2, 10);
SELECT a, b FROM upstream_1054_w ORDER BY a;
COMMIT;
SELECT count(*) FROM upstream_1054_w WHERE b > 500;

-- A widened default keeps the value that the catalog reads back.
CREATE TABLE upstream_1054_fw (a integer) USING ducklake;
INSERT INTO upstream_1054_fw VALUES (1);
BEGIN;
ALTER TABLE upstream_1054_fw ADD COLUMN b real DEFAULT 3.14;
ALTER TABLE upstream_1054_fw ALTER b TYPE double precision;
COMMIT;
SELECT count(*) FROM upstream_1054_fw WHERE b = 3.14;

-- A column added while every row is deleted does not keep the default of the deleted rows.
CREATE TABLE upstream_1054_e (a integer) USING ducklake;
INSERT INTO upstream_1054_e VALUES (1);
BEGIN;
DELETE FROM upstream_1054_e;
ALTER TABLE upstream_1054_e ADD COLUMN b integer DEFAULT 1000;
COMMIT;
INSERT INTO upstream_1054_e VALUES (2, 10);
SELECT max(b) FROM upstream_1054_e;

-- A column added to a table whose record count is unknown keeps the default of the older rows.
CREATE TABLE upstream_1054_uc (a integer) USING ducklake;
INSERT INTO upstream_1054_uc VALUES (1), (2);
UPDATE ducklake.ducklake_table_stats SET record_count = NULL
WHERE table_id IN (SELECT table_id FROM ducklake.ducklake_table WHERE table_name = 'upstream_1054_uc');
CALL ducklake.recycle_ddb();
BEGIN;
ALTER TABLE upstream_1054_uc ADD COLUMN b integer DEFAULT 42;
INSERT INTO upstream_1054_uc VALUES (3, 10);
COMMIT;
SELECT count(*) FROM upstream_1054_uc WHERE b = 42;

-- A rewrite keeps the statistics of a column that the older files do not hold.
CALL ducklake.set_option('rewrite_delete_threshold', 0);
CREATE TABLE upstream_1054_rw (a integer) USING ducklake;
INSERT INTO upstream_1054_rw SELECT g FROM generate_series(0, 9) AS g;
ALTER TABLE upstream_1054_rw ADD COLUMN b integer DEFAULT 42;
INSERT INTO upstream_1054_rw SELECT g + 100, g + 10 FROM generate_series(0, 10) AS g;
DELETE FROM upstream_1054_rw WHERE a = 100;
SELECT r['files_processed']::bigint AS files_processed
FROM ducklake.rewrite_data_files('upstream_1054_rw'::regclass) AS r;
SELECT (SELECT count(*) FROM upstream_1054_rw WHERE b = 42) AS defaults, (SELECT max(b) FROM upstream_1054_rw) AS max_b;

-- And of a column that the older inlined rows do not hold.
CREATE TABLE upstream_1054_ri (a integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 5, 'upstream_1054_ri'::regclass);
INSERT INTO upstream_1054_ri VALUES (1), (2);
ALTER TABLE upstream_1054_ri ADD COLUMN b integer DEFAULT 42;
INSERT INTO upstream_1054_ri SELECT g + 100, g + 10 FROM generate_series(0, 10) AS g;
DELETE FROM upstream_1054_ri WHERE a = 100;
SELECT r['files_processed']::bigint AS files_processed
FROM ducklake.rewrite_data_files('upstream_1054_ri'::regclass) AS r;
SELECT (SELECT count(*) FROM upstream_1054_ri WHERE b = 42) AS defaults, (SELECT max(b) FROM upstream_1054_ri) AS max_b;

-- And of a column that only the newer inlined rows hold, when the rewrite creates no file.
CREATE TABLE upstream_1054_rn (a integer) USING ducklake;
INSERT INTO upstream_1054_rn SELECT g FROM generate_series(0, 9) AS g;
ALTER TABLE upstream_1054_rn ADD COLUMN b integer DEFAULT 42;
CALL ducklake.set_option('data_inlining_row_limit', 5, 'upstream_1054_rn'::regclass);
INSERT INTO upstream_1054_rn VALUES (100, 1), (101, 1);
DELETE FROM upstream_1054_rn WHERE a >= 100;
SELECT count(*) >= 0 AS flushed FROM ducklake.flush_inlined_data('upstream_1054_rn'::regclass);
INSERT INTO upstream_1054_rn VALUES (200, 7);
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.rewrite_data_files('upstream_1054_rn'::regclass) AS r;
CALL ducklake.recycle_ddb();
SELECT (SELECT count(*) FROM upstream_1054_rn WHERE b = 42) AS defaults, (SELECT max(b) FROM upstream_1054_rn) AS max_b;

DROP TABLE upstream_1054_tbl, upstream_1054_t, upstream_1054_f, upstream_1054_n, upstream_1054_r, upstream_1054_w,
    upstream_1054_fw, upstream_1054_e, upstream_1054_uc, upstream_1054_rw, upstream_1054_ri, upstream_1054_rn;
DELETE FROM ducklake.ducklake_metadata WHERE key = 'data_inlining_row_limit' AND scope = 'table';
CALL ducklake.set_option('rewrite_delete_threshold', 0.95);
