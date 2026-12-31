# Upstream: test/sql/retry/max_retry_count_zero_conflict.test
# A commit that is not retried reports that the retry count is exhausted.
# The insert-into-dropped-table case is omitted: PostgreSQL's table lock serializes DROP TABLE and INSERT.
setup { DROP TABLE IF EXISTS upstream_iso_retry_zero, upstream_iso_retry_zero_a, upstream_iso_retry_zero_b; }
setup { CALL ducklake.set_option('data_inlining_row_limit', 0); }
setup { CREATE TABLE upstream_iso_retry_zero (i integer) USING ducklake; }

session s1
step s1_begin { BEGIN; }
step s1_insert { INSERT INTO upstream_iso_retry_zero VALUES (1); }
step s1_create { CREATE TABLE upstream_iso_retry_zero_a USING ducklake AS SELECT 1 AS x; }
step s1_commit { COMMIT; }
step s1_drop { DROP TABLE upstream_iso_retry_zero_a; }

session s2
step s2_no_retry { SELECT ducklake.raw_query('SET ducklake_max_retry_count = 0'); }
step s2_begin { BEGIN; }
step s2_insert { INSERT INTO upstream_iso_retry_zero VALUES (2); }
step s2_commit { COMMIT; }
step s2_rollback { ROLLBACK; }

session s3
step s3_no_retry { SELECT ducklake.raw_query('SET ducklake_max_retry_count = 0'); }
step s3_begin { BEGIN; }
step s3_create { CREATE TABLE upstream_iso_retry_zero_b USING ducklake AS SELECT 2 AS x; }
step s3_commit { COMMIT; }
step s3_rollback { ROLLBACK; }

session checker
step check { SELECT * FROM upstream_iso_retry_zero ORDER BY i; }
step check_b { SELECT to_regclass('upstream_iso_retry_zero_b') IS NULL AS not_created; }
teardown { DROP TABLE IF EXISTS upstream_iso_retry_zero, upstream_iso_retry_zero_a, upstream_iso_retry_zero_b; }

# two inserts do not conflict, so the second one would succeed with a retry
permutation s2_no_retry s1_begin s2_begin s1_insert s2_insert s1_commit s2_commit s2_rollback check
# a table that another transaction created and dropped in the meantime is no conflict
permutation s3_no_retry s1_begin s3_begin s1_create s3_create s1_commit s1_drop s3_commit s3_rollback check_b
