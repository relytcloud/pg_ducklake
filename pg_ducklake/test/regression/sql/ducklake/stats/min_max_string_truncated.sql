-- Upstream: test/sql/stats/min_max_string_truncated.test
-- MIN/MAX over strings must not fold truncated stats into values that do not exist.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_min_max_str_trunc (s text) USING ducklake;
INSERT INTO upstream_min_max_str_trunc VALUES ('B' || repeat(chr(129414), 300)), ('A');
SELECT min(s) = 'A' AS min_ok, max(s) = 'B' || repeat(chr(129414), 300) AS max_ok
FROM upstream_min_max_str_trunc;
-- Same result when the stats are served from the catalog by a fresh DuckDB instance.
CALL ducklake.recycle_ddb();
SELECT min(s) = 'A' AS min_ok, max(s) = 'B' || repeat(chr(129414), 300) AS max_ok
FROM upstream_min_max_str_trunc;
DROP TABLE upstream_min_max_str_trunc;
