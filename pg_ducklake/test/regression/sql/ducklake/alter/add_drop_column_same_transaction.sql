-- Upstream: test/sql/alter/add_drop_column_same_transaction.test
-- A column added and dropped in one transaction keeps its field id taken.
-- Skip: STRUCT columns and nested-field ALTERs have no PostgreSQL spelling; an array column stands in for the nested case.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_adsame_t (id integer) USING ducklake;
BEGIN;
ALTER TABLE upstream_adsame_t ADD COLUMN c1 integer;
INSERT INTO upstream_adsame_t VALUES (1, 100);
ALTER TABLE upstream_adsame_t DROP COLUMN c1;
COMMIT;
SELECT * FROM upstream_adsame_t;
ALTER TABLE upstream_adsame_t ADD COLUMN c2 integer DEFAULT 0;
SELECT * FROM upstream_adsame_t;
SELECT count(*) FROM upstream_adsame_t WHERE c2 = 0;
-- renamed before it is dropped
BEGIN;
ALTER TABLE upstream_adsame_t ADD COLUMN c3 integer;
INSERT INTO upstream_adsame_t VALUES (2, 0, 200);
ALTER TABLE upstream_adsame_t RENAME COLUMN c3 TO c4;
ALTER TABLE upstream_adsame_t DROP COLUMN c4;
COMMIT;
ALTER TABLE upstream_adsame_t ADD COLUMN c5 integer;
SELECT * FROM upstream_adsame_t ORDER BY id;
-- a table created in the same transaction
BEGIN;
CREATE TABLE upstream_adsame_u (id integer) USING ducklake;
ALTER TABLE upstream_adsame_u ADD COLUMN c1 integer;
INSERT INTO upstream_adsame_u VALUES (1, 100);
ALTER TABLE upstream_adsame_u DROP COLUMN c1;
COMMIT;
ALTER TABLE upstream_adsame_u ADD COLUMN c2 integer DEFAULT 0;
SELECT * FROM upstream_adsame_u;
-- a nested column
CREATE TABLE upstream_adsame_v (id integer) USING ducklake;
BEGIN;
ALTER TABLE upstream_adsame_v ADD COLUMN s integer[];
INSERT INTO upstream_adsame_v VALUES (1, ARRAY[10, 20]);
ALTER TABLE upstream_adsame_v DROP COLUMN s;
COMMIT;
ALTER TABLE upstream_adsame_v ADD COLUMN c1 integer DEFAULT 0;
ALTER TABLE upstream_adsame_v ADD COLUMN c2 integer DEFAULT 1;
ALTER TABLE upstream_adsame_v ADD COLUMN c3 integer DEFAULT 2;
SELECT * FROM upstream_adsame_v;
DROP TABLE upstream_adsame_t, upstream_adsame_u, upstream_adsame_v;
