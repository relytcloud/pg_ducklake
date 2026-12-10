-- Upstream: test/sql/functions/ducklake_commit_null_retry_options.test
-- NULL retry options of ducklake_commit keep the defaults, while NULL positional arguments are rejected.
-- ducklake_commit has no ducklake.* wrapper, so it is called through ducklake.query.
SELECT count(*) >= 0 AS attached FROM ducklake.options();

\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_commit('upstream_missing_schema', 1, max_retry_count => NULL, retry_wait_ms => NULL, retry_backoff => NULL)$$);
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Server-side ducklake_commit%upstream_missing_schema%' AS reached_commit;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_commit('upstream_missing_schema', 1, max_retry_count => 2, retry_wait_ms => NULL)$$);
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Server-side ducklake_commit%upstream_missing_schema%' AS reached_commit;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_commit(NULL, 1, max_retry_count => NULL)$$);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
