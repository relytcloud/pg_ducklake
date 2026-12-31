-- Upstream: test/sql/default/cast_defaults_not_literal.test
-- the cast fails, so the default is evaluated (and fails) when a row uses it
CREATE TABLE upstream_cast_bad_default (i integer, j integer DEFAULT 'abc'::text::integer) USING ducklake;
\set VERBOSITY sqlstate
INSERT INTO upstream_cast_bad_default (i) VALUES (1);
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Could not convert string ''abc'' to INT32%' AS conversion_error;
INSERT INTO upstream_cast_bad_default VALUES (1, 2);
SELECT * FROM upstream_cast_bad_default;
-- JSON is not a built-in DuckDB type
CREATE TABLE upstream_cast_json_default (i integer, j json DEFAULT '{"k": 1}'::json) USING ducklake;
INSERT INTO upstream_cast_json_default (i) VALUES (1);
SELECT * FROM upstream_cast_json_default;
DROP TABLE upstream_cast_bad_default, upstream_cast_json_default;
