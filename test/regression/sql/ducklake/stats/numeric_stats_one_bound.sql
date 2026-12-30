-- Upstream: test/sql/stats/numeric_stats_one_bound.test
-- Skip: PostgreSQL has no HUGEINT or UHUGEINT types, so only the INTEGER case is kept.
-- A numeric column with a missing bound gives unknown statistics instead of an empty range.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_one_bound_min (v integer) USING ducklake;
CREATE TABLE upstream_one_bound_max (v integer) USING ducklake;
INSERT INTO upstream_one_bound_min VALUES (0), (20);
INSERT INTO upstream_one_bound_max VALUES (0), (20);
UPDATE ducklake.ducklake_table_column_stats SET min_value = NULL
WHERE table_id = (SELECT table_id FROM ducklake.ducklake_table
                  WHERE table_name = 'upstream_one_bound_min' AND end_snapshot IS NULL);
UPDATE ducklake.ducklake_table_column_stats SET max_value = NULL
WHERE table_id = (SELECT table_id FROM ducklake.ducklake_table
                  WHERE table_name = 'upstream_one_bound_max' AND end_snapshot IS NULL);
CALL ducklake.recycle_ddb();
SELECT * FROM ducklake.query($$
  SELECT t, s.min IS NULL AS no_min, s.max IS NULL AS no_max
  FROM ((SELECT 'min' AS t, stats(v) AS s FROM pgducklake.public.upstream_one_bound_min LIMIT 1)
        UNION ALL (SELECT 'max', stats(v) FROM pgducklake.public.upstream_one_bound_max LIMIT 1))
  ORDER BY t $$);
SELECT count(*) FROM upstream_one_bound_min WHERE v > 10;
SELECT count(*) FROM upstream_one_bound_min WHERE v < 10;
SELECT count(*) FROM upstream_one_bound_max WHERE v > 10;
SELECT count(*) FROM upstream_one_bound_max WHERE v < 10;
DROP TABLE upstream_one_bound_min;
DROP TABLE upstream_one_bound_max;
CALL ducklake.set_option('data_inlining_row_limit', 0);
