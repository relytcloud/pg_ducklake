-- Upstream: test/sql/transaction/options_in_transaction.test
-- ducklake.options() shows the tables and schemas as the transaction sees them.
CREATE SCHEMA upstream_options_txn;
CREATE SCHEMA upstream_options_txn_s;
CREATE TABLE upstream_options_txn.t (i integer) USING ducklake;
CREATE TABLE upstream_options_txn_s.keep (i integer) USING ducklake;
CALL ducklake.set_option('parquet_row_group_size', '1111', 'upstream_options_txn.t'::regclass);
CALL ducklake.set_option('parquet_row_group_size', '2222', 'upstream_options_txn_s'::regnamespace);

BEGIN;
ALTER TABLE upstream_options_txn.t RENAME TO t2;
SELECT scope, scope_entry FROM ducklake.options() WHERE value IN ('1111', '2222') ORDER BY scope;
ALTER TABLE upstream_options_txn.t2 RENAME TO t3;
-- a new table with the old name does not take the option
CREATE TABLE upstream_options_txn.t (j integer) USING ducklake;
CREATE VIEW upstream_options_txn.v AS SELECT 42 AS k;
SELECT scope_entry FROM ducklake.options() WHERE value = '1111';
ROLLBACK;
SELECT scope_entry FROM ducklake.options() WHERE value = '1111';

-- a dropped table shows no name, as after the commit
-- (pg_ducklake keeps the DuckLake schema of a dropped PostgreSQL schema, so only the table is checked)
BEGIN;
ALTER TABLE upstream_options_txn.t RENAME TO t2;
DROP TABLE upstream_options_txn.t2;
SELECT scope, scope_entry IS NULL AS unnamed FROM ducklake.options() WHERE value = '1111';
ROLLBACK;

BEGIN;
ALTER TABLE upstream_options_txn.t RENAME TO t2;
COMMIT;
SELECT scope_entry FROM ducklake.options() WHERE value = '1111';

BEGIN;
DROP TABLE upstream_options_txn.t2;
COMMIT;
SELECT scope, scope_entry IS NULL AS unnamed FROM ducklake.options() WHERE value = '1111';

DROP TABLE upstream_options_txn_s.keep;
DROP SCHEMA upstream_options_txn_s;

DELETE FROM ducklake.ducklake_metadata WHERE key = 'parquet_row_group_size' AND value IN ('1111', '2222');
DROP SCHEMA upstream_options_txn;
