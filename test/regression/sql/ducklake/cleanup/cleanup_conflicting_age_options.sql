-- Upstream: test/sql/cleanup/cleanup_conflicting_age_options.test
-- The cleanup functions reject cleanup_all together with older_than, naming the function in the error.
-- The ducklake.* wrappers cannot pass both options, so the DuckLake functions are called through ducklake.query.

-- both options are accepted on their own
SELECT count(*) >= 0 AS ok
FROM ducklake.query($$SELECT * FROM ducklake_cleanup_old_files('pgducklake', cleanup_all => true, dry_run => true)$$);
SELECT count(*) >= 0 AS ok
FROM ducklake.query($$SELECT * FROM ducklake_delete_orphaned_files('pgducklake', older_than => now(), dry_run => true)$$);

\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_cleanup_old_files('pgducklake', cleanup_all => true, older_than => now())$$);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
\set VERBOSITY sqlstate
SELECT * FROM ducklake.query($$SELECT * FROM ducklake_delete_orphaned_files('pgducklake', cleanup_all => true, older_than => now())$$);
\set VERBOSITY default
SELECT split_part(:'LAST_ERROR_MESSAGE', E'\n', 1) AS error;
