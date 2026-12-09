-- Upstream: test/sql/stats/nan_column_stats.test
-- Skip: ducklake_add_data_files is not exposed, so the added-file case is omitted; the added-column case is kept.
-- real and double precision columns with NaN keep their min/max statistics, with NaN as the max.
-- Tables: f = real, d = double precision; 10 = inlined, 0 = written to files.
SET client_min_messages = warning;
\set recreate 'DROP TABLE IF EXISTS upstream_nan_stats_f10, upstream_nan_stats_f0, upstream_nan_stats_d10, upstream_nan_stats_d0; CREATE TABLE upstream_nan_stats_f10 (x real) USING ducklake; CREATE TABLE upstream_nan_stats_f0 (x real) USING ducklake; CREATE TABLE upstream_nan_stats_d10 (x double precision) USING ducklake; CREATE TABLE upstream_nan_stats_d0 (x double precision) USING ducklake; CALL ducklake.set_option(''data_inlining_row_limit'', 10, ''upstream_nan_stats_f10''::regclass); CALL ducklake.set_option(''data_inlining_row_limit'', 0, ''upstream_nan_stats_f0''::regclass); CALL ducklake.set_option(''data_inlining_row_limit'', 10, ''upstream_nan_stats_d10''::regclass); CALL ducklake.set_option(''data_inlining_row_limit'', 0, ''upstream_nan_stats_d0''::regclass);'
:recreate
INSERT INTO upstream_nan_stats_f10 VALUES ('NaN'), (42), (-42), (NULL);
INSERT INTO upstream_nan_stats_f0 VALUES ('NaN'), (42), (-42), (NULL);
INSERT INTO upstream_nan_stats_d10 VALUES ('NaN'), (42), (-42), (NULL);
INSERT INTO upstream_nan_stats_d0 VALUES ('NaN'), (42), (-42), (NULL);
SELECT * FROM ducklake.query($$
  SELECT t, (s.min)::DOUBLE = -42 AS min_ok, isnan((s.max)::DOUBLE) AS max_is_nan, s.has_null, s.has_no_null
  FROM ((SELECT 'f10' AS t, stats(x) AS s FROM pgducklake.public.upstream_nan_stats_f10 LIMIT 1)
        UNION ALL (SELECT 'f0', stats(x) FROM pgducklake.public.upstream_nan_stats_f0 LIMIT 1)
        UNION ALL (SELECT 'd10', stats(x) FROM pgducklake.public.upstream_nan_stats_d10 LIMIT 1)
        UNION ALL (SELECT 'd0', stats(x) FROM pgducklake.public.upstream_nan_stats_d0 LIMIT 1))
  ORDER BY t $$);
-- NaN is greater than every other value, so the max must not prune it.
SELECT 'f10' AS t, count(*) FILTER (WHERE x > 100) AS gt, count(*) FILTER (WHERE x < -100) AS lt,
       count(*) FILTER (WHERE x >= -42) AS ge, count(x) AS not_null FROM upstream_nan_stats_f10
UNION ALL SELECT 'f0', count(*) FILTER (WHERE x > 100), count(*) FILTER (WHERE x < -100),
       count(*) FILTER (WHERE x >= -42), count(x) FROM upstream_nan_stats_f0
UNION ALL SELECT 'd10', count(*) FILTER (WHERE x > 100), count(*) FILTER (WHERE x < -100),
       count(*) FILTER (WHERE x >= -42), count(x) FROM upstream_nan_stats_d10
UNION ALL SELECT 'd0', count(*) FILTER (WHERE x > 100), count(*) FILTER (WHERE x < -100),
       count(*) FILTER (WHERE x >= -42), count(x) FROM upstream_nan_stats_d0
ORDER BY t;
SELECT (SELECT count(*) FROM upstream_nan_stats_f10 WHERE x > 100) AS f10,
       (SELECT count(*) FROM upstream_nan_stats_f0 WHERE x > 100) AS f0,
       (SELECT count(*) FROM upstream_nan_stats_d10 WHERE x > 100) AS d10,
       (SELECT count(*) FROM upstream_nan_stats_d0 WHERE x > 100) AS d0;
-- A column with only NaN.
:recreate
INSERT INTO upstream_nan_stats_f10 VALUES ('NaN');
INSERT INTO upstream_nan_stats_f0 VALUES ('NaN');
INSERT INTO upstream_nan_stats_d10 VALUES ('NaN');
INSERT INTO upstream_nan_stats_d0 VALUES ('NaN');
SELECT 'f10' AS t, count(*) FILTER (WHERE x > 100) AS gt, count(*) FILTER (WHERE x < 100) AS lt FROM upstream_nan_stats_f10
UNION ALL SELECT 'f0', count(*) FILTER (WHERE x > 100), count(*) FILTER (WHERE x < 100) FROM upstream_nan_stats_f0
UNION ALL SELECT 'd10', count(*) FILTER (WHERE x > 100), count(*) FILTER (WHERE x < 100) FROM upstream_nan_stats_d10
UNION ALL SELECT 'd0', count(*) FILTER (WHERE x > 100), count(*) FILTER (WHERE x < 100) FROM upstream_nan_stats_d0
ORDER BY t;
-- Inlined data keeps NaN as both bounds.
SELECT * FROM ducklake.query($$
  SELECT t, s.has_null, isnan((s.min)::DOUBLE) AS min_is_nan, isnan((s.max)::DOUBLE) AS max_is_nan
  FROM ((SELECT 'f10' AS t, stats(x) AS s FROM pgducklake.public.upstream_nan_stats_f10 LIMIT 1)
        UNION ALL (SELECT 'd10', stats(x) FROM pgducklake.public.upstream_nan_stats_d10 LIMIT 1))
  ORDER BY t $$);
SELECT * FROM ducklake.query($$
  SELECT t, s.has_null
  FROM ((SELECT 'f0' AS t, stats(x) AS s FROM pgducklake.public.upstream_nan_stats_f0 LIMIT 1)
        UNION ALL (SELECT 'd0', stats(x) FROM pgducklake.public.upstream_nan_stats_d0 LIMIT 1))
  ORDER BY t $$);
INSERT INTO upstream_nan_stats_f10 VALUES (NULL);
INSERT INTO upstream_nan_stats_f0 VALUES (NULL);
INSERT INTO upstream_nan_stats_d10 VALUES (NULL);
INSERT INTO upstream_nan_stats_d0 VALUES (NULL);
SELECT * FROM ducklake.query($$
  SELECT t, s.has_null
  FROM ((SELECT 'f10' AS t, stats(x) AS s FROM pgducklake.public.upstream_nan_stats_f10 LIMIT 1)
        UNION ALL (SELECT 'f0', stats(x) FROM pgducklake.public.upstream_nan_stats_f0 LIMIT 1)
        UNION ALL (SELECT 'd10', stats(x) FROM pgducklake.public.upstream_nan_stats_d10 LIMIT 1)
        UNION ALL (SELECT 'd0', stats(x) FROM pgducklake.public.upstream_nan_stats_d0 LIMIT 1))
  ORDER BY t $$);
SELECT 'f10' AS t, count(x) AS not_null, count(*) AS total FROM upstream_nan_stats_f10
UNION ALL SELECT 'f0', count(x), count(*) FROM upstream_nan_stats_f0
UNION ALL SELECT 'd10', count(x), count(*) FROM upstream_nan_stats_d10
UNION ALL SELECT 'd0', count(x), count(*) FROM upstream_nan_stats_d0
ORDER BY t;
-- Without NaN the bounds are the plain min and max, also after deleting and refilling.
:recreate
INSERT INTO upstream_nan_stats_f10 VALUES (1), (2);
INSERT INTO upstream_nan_stats_f0 VALUES (1), (2);
INSERT INTO upstream_nan_stats_d10 VALUES (1), (2);
INSERT INTO upstream_nan_stats_d0 VALUES (1), (2);
SELECT * FROM ducklake.query($$
  SELECT t, (s.min)::DOUBLE AS min, (s.max)::DOUBLE AS max
  FROM ((SELECT 'f10' AS t, stats(x) AS s FROM pgducklake.public.upstream_nan_stats_f10 LIMIT 1)
        UNION ALL (SELECT 'f0', stats(x) FROM pgducklake.public.upstream_nan_stats_f0 LIMIT 1)
        UNION ALL (SELECT 'd10', stats(x) FROM pgducklake.public.upstream_nan_stats_d10 LIMIT 1)
        UNION ALL (SELECT 'd0', stats(x) FROM pgducklake.public.upstream_nan_stats_d0 LIMIT 1))
  ORDER BY t $$);
DELETE FROM upstream_nan_stats_f10;
DELETE FROM upstream_nan_stats_f0;
DELETE FROM upstream_nan_stats_d10;
DELETE FROM upstream_nan_stats_d0;
INSERT INTO upstream_nan_stats_f10 VALUES (1), (2);
INSERT INTO upstream_nan_stats_f0 VALUES (1), (2);
INSERT INTO upstream_nan_stats_d10 VALUES (1), (2);
INSERT INTO upstream_nan_stats_d0 VALUES (1), (2);
SELECT (SELECT sum(CASE WHEN v > 1 THEN 1 ELSE 0 END) FROM (SELECT coalesce(x, 0) AS v FROM upstream_nan_stats_f10) s) AS f10,
       (SELECT sum(CASE WHEN v > 1 THEN 1 ELSE 0 END) FROM (SELECT coalesce(x, 0) AS v FROM upstream_nan_stats_f0) s) AS f0,
       (SELECT sum(CASE WHEN v > 1 THEN 1 ELSE 0 END) FROM (SELECT coalesce(x, 0) AS v FROM upstream_nan_stats_d10) s) AS d10,
       (SELECT sum(CASE WHEN v > 1 THEN 1 ELSE 0 END) FROM (SELECT coalesce(x, 0) AS v FROM upstream_nan_stats_d0) s) AS d0;
-- An added column does not say whether it holds NaN, so no bound is taken from its default.
ALTER TABLE upstream_nan_stats_f0 ADD COLUMN y real DEFAULT 7.5;
ALTER TABLE upstream_nan_stats_d0 ADD COLUMN y double precision DEFAULT 7.5;
SELECT 'f0' AS t, min(y), max(y), count(*) FILTER (WHERE y = 7.5) AS eq FROM upstream_nan_stats_f0
UNION ALL SELECT 'd0', min(y), max(y), count(*) FILTER (WHERE y = 7.5) FROM upstream_nan_stats_d0
ORDER BY t;
SELECT * FROM ducklake.query($$
  SELECT t, s.min IS NULL AS no_min, s.max IS NULL AS no_max
  FROM ((SELECT 'f0' AS t, stats(y) AS s FROM pgducklake.public.upstream_nan_stats_f0 LIMIT 1)
        UNION ALL (SELECT 'd0', stats(y) FROM pgducklake.public.upstream_nan_stats_d0 LIMIT 1))
  ORDER BY t $$);
SELECT (SELECT sum(CASE WHEN v = 7.5 THEN 1 ELSE 0 END)
        FROM (SELECT coalesce(b.y, 0) AS v FROM upstream_nan_stats_f0 a LEFT JOIN upstream_nan_stats_f0 b ON a.x = b.x) s) AS f0,
       (SELECT sum(CASE WHEN v = 7.5 THEN 1 ELSE 0 END)
        FROM (SELECT coalesce(b.y, 0) AS v FROM upstream_nan_stats_d0 a LEFT JOIN upstream_nan_stats_d0 b ON a.x = b.x) s) AS d0;
DROP TABLE upstream_nan_stats_f10, upstream_nan_stats_f0, upstream_nan_stats_d10, upstream_nan_stats_d0;
RESET client_min_messages;
