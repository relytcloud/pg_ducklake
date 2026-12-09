-- Upstream: test/sql/default/literal_default_rendering.test
-- Time zone defaults are omitted: PostgreSQL folds them to a fixed instant at DDL time.
CREATE TABLE upstream_literal_render (a smallint DEFAULT CAST(1 AS smallint), b integer DEFAULT -1, c boolean DEFAULT false,
    d date DEFAULT DATE '2020-01-01', h double precision DEFAULT CAST(1.0 AS double precision), s text DEFAULT 'x',
    i integer DEFAULT 1 + 1) USING ducklake;
SELECT * FROM ducklake.query($$
  SELECT column_name, column_default FROM information_schema.columns
  WHERE table_catalog = 'pgducklake' AND table_name = 'upstream_literal_render' ORDER BY ordinal_position $$);
SELECT * FROM ducklake.query($$
  SELECT contains(sql, 'a SMALLINT DEFAULT(CAST(1 AS SMALLINT))') AS a_ok, contains(sql, 'b INTEGER DEFAULT(-1)') AS b_ok,
         contains(sql, 's VARCHAR DEFAULT(''x'')') AS s_ok
  FROM duckdb_tables() WHERE database_name = 'pgducklake' AND table_name = 'upstream_literal_render' $$);
INSERT INTO upstream_literal_render DEFAULT VALUES;
SELECT a, pg_typeof(a), b, c, d, h, s, i FROM upstream_literal_render;

-- a literal that does not fit its column keeps its text through a type change
CREATE TABLE upstream_literal_render_w (i integer DEFAULT 1.5, k integer) USING ducklake;
SELECT * FROM ducklake.query($$
  SELECT column_default FROM information_schema.columns
  WHERE table_catalog = 'pgducklake' AND table_name = 'upstream_literal_render_w' AND column_name = 'i' $$);
ALTER TABLE upstream_literal_render_w ALTER i TYPE double precision;
INSERT INTO upstream_literal_render_w (k) VALUES (1);
SELECT i FROM upstream_literal_render_w;
SELECT * FROM ducklake.query($$
  SELECT column_default FROM information_schema.columns
  WHERE table_catalog = 'pgducklake' AND table_name = 'upstream_literal_render_w' AND column_name = 'i' $$);

-- a FLOAT default widened to DOUBLE in a transaction is the literal and not its FLOAT rounding
CREATE TABLE upstream_literal_render_fl (f real DEFAULT 0.1, k integer) USING ducklake;
CALL ducklake.recycle_ddb();
BEGIN;
ALTER TABLE upstream_literal_render_fl ALTER f TYPE double precision;
INSERT INTO upstream_literal_render_fl (k) VALUES (1);
COMMIT;
INSERT INTO upstream_literal_render_fl (k) VALUES (2);
SELECT k, f = 0.1::double precision AS f_is_literal FROM upstream_literal_render_fl ORDER BY k;

-- expression and NULL defaults are kept through a type change
CREATE TABLE upstream_literal_render_e (v integer DEFAULT 1 + 1, n integer DEFAULT NULL) USING ducklake;
BEGIN;
ALTER TABLE upstream_literal_render_e ALTER v TYPE double precision;
ALTER TABLE upstream_literal_render_e ALTER n TYPE bigint;
INSERT INTO upstream_literal_render_e DEFAULT VALUES;
COMMIT;
INSERT INTO upstream_literal_render_e DEFAULT VALUES;
SELECT v, n FROM upstream_literal_render_e;
DROP TABLE upstream_literal_render, upstream_literal_render_w, upstream_literal_render_fl, upstream_literal_render_e;
