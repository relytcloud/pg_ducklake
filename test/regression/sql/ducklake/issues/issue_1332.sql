-- Upstream: test/sql/issues/issue_1332.test
-- Altering a committed table then renaming it in the same transaction.
CALL ducklake.set_option('data_inlining_row_limit', 0);
-- ADD COLUMN + RENAME TABLE
CREATE TABLE upstream_1332_add (id integer) USING ducklake;
BEGIN;
ALTER TABLE upstream_1332_add ADD COLUMN c0 integer DEFAULT 7;
ALTER TABLE upstream_1332_add RENAME TO upstream_1332_add2;
COMMIT;
SELECT * FROM upstream_1332_add2;
-- SET DEFAULT + RENAME TABLE
CREATE TABLE upstream_1332_def (id integer) USING ducklake;
BEGIN;
ALTER TABLE upstream_1332_def ALTER COLUMN id SET DEFAULT 5;
ALTER TABLE upstream_1332_def RENAME TO upstream_1332_def2;
COMMIT;
INSERT INTO upstream_1332_def2 DEFAULT VALUES;
SELECT * FROM upstream_1332_def2;
-- RENAME COLUMN + RENAME TABLE
CREATE TABLE upstream_1332_col (id integer) USING ducklake;
BEGIN;
ALTER TABLE upstream_1332_col RENAME COLUMN id TO id2;
ALTER TABLE upstream_1332_col RENAME TO upstream_1332_col2;
COMMIT;
SELECT id2 FROM upstream_1332_col2;
-- ALTER TYPE + RENAME TABLE
CREATE TABLE upstream_1332_type (id integer) USING ducklake;
BEGIN;
ALTER TABLE upstream_1332_type ALTER COLUMN id TYPE bigint;
ALTER TABLE upstream_1332_type RENAME TO upstream_1332_type2;
COMMIT;
SELECT id, pg_typeof(id) FROM upstream_1332_type2;
-- RENAME TABLE twice
CREATE TABLE upstream_1332_rr (id integer) USING ducklake;
BEGIN;
ALTER TABLE upstream_1332_rr RENAME TO upstream_1332_rr_mid;
ALTER TABLE upstream_1332_rr_mid RENAME TO upstream_1332_rr2;
COMMIT;
SELECT id FROM upstream_1332_rr2;
-- COMMENT ON TABLE + RENAME TABLE (PostgreSQL rejects a rename to the same name, so rename away and back)
CREATE TABLE upstream_1332_same (id integer) USING ducklake;
INSERT INTO upstream_1332_same VALUES (42);
BEGIN;
COMMENT ON TABLE upstream_1332_same IS 'hello';
ALTER TABLE upstream_1332_same RENAME TO upstream_1332_same_tmp;
ALTER TABLE upstream_1332_same_tmp RENAME TO upstream_1332_same;
COMMIT;
SELECT id FROM upstream_1332_same;
SELECT obj_description('upstream_1332_same'::regclass);
-- ADD COLUMN + RENAME TABLE away and back: the column and its default survive
CREATE TABLE upstream_1332_same_add (id integer) USING ducklake;
INSERT INTO upstream_1332_same_add VALUES (100);
BEGIN;
ALTER TABLE upstream_1332_same_add ADD COLUMN c0 integer DEFAULT 7;
ALTER TABLE upstream_1332_same_add RENAME TO upstream_1332_same_add_tmp;
ALTER TABLE upstream_1332_same_add_tmp RENAME TO upstream_1332_same_add;
COMMIT;
INSERT INTO upstream_1332_same_add (id) VALUES (200);
SELECT * FROM upstream_1332_same_add ORDER BY id;
-- RENAME TABLE to the same name in a different case: the new casing sticks
CREATE TABLE upstream_1332_case (id integer) USING ducklake;
INSERT INTO upstream_1332_case VALUES (1);
BEGIN;
COMMENT ON TABLE upstream_1332_case IS 'hello';
ALTER TABLE upstream_1332_case RENAME TO "UPSTREAM_1332_CASE";
COMMIT;
SELECT id FROM "UPSTREAM_1332_CASE";
SELECT obj_description('"UPSTREAM_1332_CASE"'::regclass);
-- CREATE + RENAME TABLE away and back in one transaction
BEGIN;
CREATE TABLE upstream_1332_same_local (id integer) USING ducklake;
INSERT INTO upstream_1332_same_local VALUES (5);
ALTER TABLE upstream_1332_same_local RENAME TO upstream_1332_same_local_tmp;
ALTER TABLE upstream_1332_same_local_tmp RENAME TO upstream_1332_same_local;
COMMIT;
SELECT id FROM upstream_1332_same_local;
-- RENAME TABLE first, then alter a column in the same transaction
CREATE TABLE upstream_1332_rev (id integer) USING ducklake;
BEGIN;
ALTER TABLE upstream_1332_rev RENAME TO upstream_1332_rev2;
ALTER TABLE upstream_1332_rev2 ADD COLUMN c0 integer DEFAULT 7;
COMMIT;
SELECT * FROM upstream_1332_rev2;
-- ALTER + RENAME + ALTER + RENAME
CREATE TABLE upstream_1332_chain (id integer) USING ducklake;
BEGIN;
ALTER TABLE upstream_1332_chain ADD COLUMN x integer DEFAULT 1;
ALTER TABLE upstream_1332_chain RENAME TO upstream_1332_chain2;
ALTER TABLE upstream_1332_chain2 ADD COLUMN y integer DEFAULT 2;
ALTER TABLE upstream_1332_chain2 RENAME TO upstream_1332_chain3;
COMMIT;
SELECT * FROM upstream_1332_chain3;
-- CREATE + ADD COLUMN + RENAME all in one transaction
BEGIN;
CREATE TABLE upstream_1332_local (id integer) USING ducklake;
ALTER TABLE upstream_1332_local ADD COLUMN c0 integer DEFAULT 3;
ALTER TABLE upstream_1332_local RENAME TO upstream_1332_local2;
COMMIT;
SELECT * FROM upstream_1332_local2;
-- ADD COLUMN + RENAME, then insert and read in a later transaction
CREATE TABLE upstream_1332_data (id integer) USING ducklake;
INSERT INTO upstream_1332_data VALUES (100);
BEGIN;
ALTER TABLE upstream_1332_data ADD COLUMN c0 integer DEFAULT 7;
ALTER TABLE upstream_1332_data RENAME TO upstream_1332_data2;
COMMIT;
INSERT INTO upstream_1332_data2 (id) VALUES (200);
SELECT * FROM upstream_1332_data2 ORDER BY id;
-- ROLLBACK of ADD COLUMN + RENAME leaves the original table untouched
CREATE TABLE upstream_1332_rb (id integer) USING ducklake;
INSERT INTO upstream_1332_rb VALUES (42);
BEGIN;
ALTER TABLE upstream_1332_rb ADD COLUMN c0 integer DEFAULT 7;
ALTER TABLE upstream_1332_rb RENAME TO upstream_1332_rb2;
ROLLBACK;
SELECT * FROM upstream_1332_rb;
SELECT to_regclass('upstream_1332_rb2') IS NULL AS renamed_table_absent;
-- The same with inlined data, including a fresh catalog load
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_1332_in (id integer) USING ducklake;
INSERT INTO upstream_1332_in VALUES (1), (2);
BEGIN;
ALTER TABLE upstream_1332_in ADD COLUMN c0 integer DEFAULT 7;
ALTER TABLE upstream_1332_in RENAME TO upstream_1332_in2;
COMMIT;
SELECT * FROM upstream_1332_in2 ORDER BY id;
CALL ducklake.set_option('data_inlining_row_limit', 0);
-- Force a fresh catalog load to prove the metadata is intact
CALL ducklake.recycle_ddb();
SELECT * FROM upstream_1332_in2 ORDER BY id;
SELECT * FROM upstream_1332_add2;
SELECT * FROM upstream_1332_chain3;
SELECT * FROM upstream_1332_local2;
SELECT * FROM upstream_1332_data2 ORDER BY id;
SELECT id2 FROM upstream_1332_col2;
SELECT id FROM upstream_1332_same;
SELECT * FROM upstream_1332_same_add ORDER BY id;
SELECT id FROM "UPSTREAM_1332_CASE";
SELECT id FROM upstream_1332_same_local;
SELECT t.table_name, tag.value AS comment
FROM ducklake.ducklake_table t JOIN ducklake.ducklake_tag tag ON tag.object_id = t.table_id
WHERE t.table_name IN ('upstream_1332_same', 'UPSTREAM_1332_CASE')
  AND t.end_snapshot IS NULL AND tag.end_snapshot IS NULL AND tag.key = 'comment'
ORDER BY t.table_name COLLATE "C";
-- Every renamed table has exactly one live row in ducklake_table
SELECT table_name FROM ducklake.ducklake_table
WHERE end_snapshot IS NULL AND (table_name LIKE 'upstream_1332_%' OR table_name = 'UPSTREAM_1332_CASE')
ORDER BY table_name COLLATE "C";
DROP TABLE upstream_1332_add2, upstream_1332_def2, upstream_1332_col2, upstream_1332_type2, upstream_1332_rr2,
    upstream_1332_same, upstream_1332_same_add, "UPSTREAM_1332_CASE", upstream_1332_same_local, upstream_1332_rev2,
    upstream_1332_chain3, upstream_1332_local2, upstream_1332_data2, upstream_1332_rb, upstream_1332_in2;
