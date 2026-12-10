-- Upstream: test/sql/stats/nan_column_stats_missing_min.test
-- A real or double precision column with NaN and no stored min keeps its min unknown.
-- Tables: f = real, d = double precision; 10 = inlined, 0 = written to files.
CREATE TABLE upstream_nan_missing_min_f10 (x real) USING ducklake;
CREATE TABLE upstream_nan_missing_min_f0 (x real) USING ducklake;
CREATE TABLE upstream_nan_missing_min_d10 (x double precision) USING ducklake;
CREATE TABLE upstream_nan_missing_min_d0 (x double precision) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_nan_missing_min_f10'::regclass);
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_nan_missing_min_f0'::regclass);
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_nan_missing_min_d10'::regclass);
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_nan_missing_min_d0'::regclass);
INSERT INTO upstream_nan_missing_min_f10 VALUES (1), (2), ('NaN');
INSERT INTO upstream_nan_missing_min_f0 VALUES (1), (2), ('NaN');
INSERT INTO upstream_nan_missing_min_d10 VALUES (1), (2), ('NaN');
INSERT INTO upstream_nan_missing_min_d0 VALUES (1), (2), ('NaN');
UPDATE ducklake.ducklake_table_column_stats SET min_value = NULL
WHERE table_id IN (SELECT table_id FROM ducklake.ducklake_table
                   WHERE table_name LIKE 'upstream_nan_missing_min_%' AND end_snapshot IS NULL);
CALL ducklake.recycle_ddb();
SELECT * FROM ducklake.query($$
  SELECT t, s.min IS NULL AS no_min, s.has_null, s.has_no_null
  FROM ((SELECT 'f10' AS t, stats(x) AS s FROM pgducklake.public.upstream_nan_missing_min_f10 LIMIT 1)
        UNION ALL (SELECT 'f0', stats(x) FROM pgducklake.public.upstream_nan_missing_min_f0 LIMIT 1)
        UNION ALL (SELECT 'd10', stats(x) FROM pgducklake.public.upstream_nan_missing_min_d10 LIMIT 1)
        UNION ALL (SELECT 'd0', stats(x) FROM pgducklake.public.upstream_nan_missing_min_d0 LIMIT 1))
  ORDER BY t $$);
SELECT 'f10' AS t, count(*) FILTER (WHERE x < 10) AS lt, count(*) FILTER (WHERE x > 10) AS gt FROM upstream_nan_missing_min_f10
UNION ALL SELECT 'f0', count(*) FILTER (WHERE x < 10), count(*) FILTER (WHERE x > 10) FROM upstream_nan_missing_min_f0
UNION ALL SELECT 'd10', count(*) FILTER (WHERE x < 10), count(*) FILTER (WHERE x > 10) FROM upstream_nan_missing_min_d10
UNION ALL SELECT 'd0', count(*) FILTER (WHERE x < 10), count(*) FILTER (WHERE x > 10) FROM upstream_nan_missing_min_d0
ORDER BY t;
DROP TABLE upstream_nan_missing_min_f10, upstream_nan_missing_min_f0, upstream_nan_missing_min_d10, upstream_nan_missing_min_d0;
