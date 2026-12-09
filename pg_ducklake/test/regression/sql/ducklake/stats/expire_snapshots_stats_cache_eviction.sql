-- Upstream: test/sql/stats/expire_snapshots_stats_cache_eviction.test
-- Skip: the metadata catalog is read through SPI, which leaves no DuckDB QueryLog to prove the eviction query is absent.
-- Expiring snapshots evicts their cached stats and leaves later reads correct.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_expire_stats_a USING ducklake AS SELECT 1 AS v;
CREATE TABLE upstream_expire_stats_b USING ducklake AS SELECT 2 AS v;
INSERT INTO upstream_expire_stats_a VALUES (3);
-- Load the stats of both tables into the cache.
SELECT (SELECT max(v) FROM upstream_expire_stats_a) + (SELECT max(v) FROM upstream_expire_stats_b) AS total;
INSERT INTO upstream_expire_stats_a VALUES (4);
SELECT * FROM ducklake.query($$
  SELECT count(*) > 0 AS expired FROM ducklake_expire_snapshots('pgducklake', older_than => now()) $$);
SELECT (SELECT array_agg(v ORDER BY v) FROM upstream_expire_stats_a) AS a,
       (SELECT array_agg(v) FROM upstream_expire_stats_b) AS b;
SELECT (SELECT max(v) FROM upstream_expire_stats_a) + (SELECT max(v) FROM upstream_expire_stats_b) AS total;
DROP TABLE upstream_expire_stats_a;
DROP TABLE upstream_expire_stats_b;
