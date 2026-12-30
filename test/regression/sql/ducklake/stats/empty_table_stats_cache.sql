-- Upstream: test/sql/stats/empty_table_stats_cache.test
-- Cached stats of an empty table are invalidated by inserts, deletes, and refills.
CREATE TABLE upstream_empty_stats_cache (a integer, b integer, c integer) USING ducklake;
SELECT count(*) FROM upstream_empty_stats_cache;
SELECT count(*) FROM upstream_empty_stats_cache;
SELECT * FROM upstream_empty_stats_cache;
INSERT INTO upstream_empty_stats_cache SELECT i, i * 2, i * 3 FROM generate_series(0, 999) AS g(i);
SELECT count(*) FROM upstream_empty_stats_cache;
SELECT * FROM upstream_empty_stats_cache WHERE a = 500;
SELECT min(a), max(a) FROM upstream_empty_stats_cache;
SELECT count(*) FROM upstream_empty_stats_cache WHERE a > 100000;
DELETE FROM upstream_empty_stats_cache;
SELECT count(*) FROM upstream_empty_stats_cache;
SELECT min(a), max(a) FROM upstream_empty_stats_cache;
INSERT INTO upstream_empty_stats_cache VALUES (7, 8, 9);
SELECT * FROM upstream_empty_stats_cache;
SELECT min(a), max(a) FROM upstream_empty_stats_cache;
DROP TABLE upstream_empty_stats_cache;
