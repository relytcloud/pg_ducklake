-- Upstream: test/sql/issues/issue_1267_flush_rollback.test
-- A flush of inlined data that does not commit keeps the inlined rows.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_issue_1267_t (i integer) USING ducklake;
INSERT INTO upstream_issue_1267_t SELECT g FROM generate_series(0, 4) AS g;
BEGIN;
SELECT count(*) AS flushed_tables FROM ducklake.flush_inlined_data('upstream_issue_1267_t'::regclass);
-- The flushing transaction reads the flushed rows once and has nothing left to flush.
SELECT count(*), sum(i) FROM upstream_issue_1267_t;
SELECT count(*) AS flushed_tables FROM ducklake.flush_inlined_data('upstream_issue_1267_t'::regclass);
SELECT count(*), sum(i) FROM upstream_issue_1267_t;
ROLLBACK;
SELECT count(*), sum(i) FROM upstream_issue_1267_t;
SELECT count(*) AS data_files
FROM ducklake.ducklake_data_file f JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_issue_1267_t';

-- A flush of inlined file deletions that does not commit keeps them.
CREATE TABLE upstream_issue_1267_d USING ducklake AS SELECT g AS i FROM generate_series(0, 99) AS g;
DELETE FROM upstream_issue_1267_d WHERE i = 20;
BEGIN;
SELECT count(*) >= 0 AS flushed FROM ducklake.flush_inlined_data('upstream_issue_1267_d'::regclass);
SELECT count(*) FROM upstream_issue_1267_d;
ROLLBACK;
SELECT count(*) FROM upstream_issue_1267_d;

-- A flush keeps the inlined file deletions made after it in the same transaction.
BEGIN;
SELECT count(*) >= 0 AS flushed FROM ducklake.flush_inlined_data('upstream_issue_1267_d'::regclass);
DELETE FROM upstream_issue_1267_d WHERE i = 25;
COMMIT;
SELECT count(*) FROM upstream_issue_1267_d;

-- A flush whose commit fails keeps the inlined rows and inlined file deletions.
INSERT INTO upstream_issue_1267_t VALUES (100);
CALL ducklake.set_option('require_commit_message', true);
\set VERBOSITY sqlstate
SELECT count(*) AS flushed_tables FROM ducklake.flush_inlined_data('upstream_issue_1267_t'::regclass);
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Commit Information for the snapshot is required%' AS expected_error;
CALL ducklake.set_option('require_commit_message', false);
SELECT count(*), sum(i) FROM upstream_issue_1267_t;
SELECT count(*) FROM upstream_issue_1267_d;
DROP TABLE upstream_issue_1267_t;
DROP TABLE upstream_issue_1267_d;
CALL ducklake.set_option('data_inlining_row_limit', 0);
