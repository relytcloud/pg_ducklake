-- Upstream: test/sql/default/set_default_expression.test
-- Omitted: STRUCT defaults (no PostgreSQL spelling) and the timestamptz string default (PostgreSQL folds it to an instant at DDL time).
CREATE TABLE upstream_setdef_t (i integer, c integer) USING ducklake;
INSERT INTO upstream_setdef_t VALUES (0, 0);
ALTER TABLE upstream_setdef_t RENAME TO upstream_setdef_renamed;
ALTER TABLE upstream_setdef_renamed ALTER c SET DEFAULT round(pi());
-- an added column keeps NULL in the existing rows
ALTER TABLE upstream_setdef_renamed ADD COLUMN d integer;
ALTER TABLE upstream_setdef_renamed ALTER d SET DEFAULT CAST('5' AS integer);
ALTER TABLE upstream_setdef_renamed RENAME COLUMN c TO c_renamed;
ALTER TABLE upstream_setdef_renamed ALTER c_renamed SET DEFAULT round(pi()) + 1;
INSERT INTO upstream_setdef_renamed (i) VALUES (1);
-- a column added in this transaction only takes a default that ADD COLUMN takes
BEGIN;
ALTER TABLE upstream_setdef_renamed ADD COLUMN e integer;
ALTER TABLE upstream_setdef_renamed ALTER e SET DEFAULT 2 * 3;
ROLLBACK;
BEGIN;
ALTER TABLE upstream_setdef_renamed ADD COLUMN e integer;
ALTER TABLE upstream_setdef_renamed ALTER e SET DEFAULT CAST('6' AS integer);
INSERT INTO upstream_setdef_renamed (i) VALUES (2);
COMMIT;
SELECT i, c_renamed, d, e FROM upstream_setdef_renamed ORDER BY i;
-- a table created in the same transaction
BEGIN;
CREATE TABLE upstream_setdef_local (i integer, c integer) USING ducklake;
ALTER TABLE upstream_setdef_local ALTER c SET DEFAULT round(pi());
INSERT INTO upstream_setdef_local (i) VALUES (1);
COMMIT;
CALL ducklake.recycle_ddb();
INSERT INTO upstream_setdef_renamed (i) VALUES (3);
INSERT INTO upstream_setdef_local (i) VALUES (2);
SELECT i, c_renamed, d, e FROM upstream_setdef_renamed WHERE i = 3;
SELECT i, c FROM upstream_setdef_local ORDER BY i;
-- ADD COLUMN still needs a constant for the existing rows
ALTER TABLE upstream_setdef_renamed ADD COLUMN f double precision DEFAULT random();
DROP TABLE upstream_setdef_renamed, upstream_setdef_local;
