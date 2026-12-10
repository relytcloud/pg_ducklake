-- Upstream: test/sql/functions/ducklake_commit_prepared.test
-- A prepared ducklake_commit runs the commit on every execution.
-- ducklake_commit has no ducklake.* wrapper, so it is called through ducklake.query.
-- count(*) gives the prepared statement a fixed result type on every PostgreSQL version.
SELECT count(*) >= 0 AS attached FROM ducklake.options();

PREPARE upstream_commit_prepared AS
SELECT count(*) FROM ducklake.query($$SELECT * FROM ducklake_commit('upstream_missing_schema', 1)$$);
\set VERBOSITY sqlstate
EXECUTE upstream_commit_prepared;
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Server-side ducklake_commit%upstream_missing_schema%' AS reached_commit;
\set VERBOSITY sqlstate
EXECUTE upstream_commit_prepared;
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Server-side ducklake_commit%upstream_missing_schema%' AS reached_commit;
DEALLOCATE upstream_commit_prepared;
