-- Upstream: test/sql/retry/max_retry_count_limit.test
CREATE TABLE upstream_retry_limit (i integer) USING ducklake;
INSERT INTO upstream_retry_limit SELECT 1;
SELECT ducklake.raw_query($$ SET ducklake_max_retry_count = 18446744073709551615 $$);
SELECT ducklake.raw_query($$ SET ducklake_retry_wait_ms = 18446744073709551615 $$);
SELECT * FROM ducklake.query($$
  SELECT current_setting('ducklake_max_retry_count') AS max_retry_count,
         current_setting('ducklake_retry_wait_ms') AS retry_wait_ms
$$);
INSERT INTO upstream_retry_limit SELECT 2;
CREATE TABLE upstream_retry_limit2 USING ducklake AS SELECT 42 AS x;
CALL ducklake.recycle_ddb();
SELECT (SELECT array_agg(i ORDER BY i) FROM upstream_retry_limit) AS i, (SELECT x FROM upstream_retry_limit2) AS x;
DROP TABLE upstream_retry_limit, upstream_retry_limit2;
