-- Upstream: test/sql/stats/tstz_retype_infinite_bounds.test
-- Skip: the catalog written by DuckDB 1.5.6 needs a second lake attached with AUTOMATIC_MIGRATION, so that case is omitted.
-- Table statistics with only one known bound leave the other side of the range unknown.
SET TimeZone = 'UTC';
CALL ducklake.recycle_ddb();
CALL ducklake.set_option('data_inlining_row_limit', 0);
-- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
CREATE FUNCTION upstream_tstz_inf_plan(q text, pat text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE line text; plan text;
BEGIN
  FOR i IN 1..2 LOOP
    plan := '';
    FOR line IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) ' || q LOOP
      plan := plan || line || E'\n';
    END LOOP;
  END LOOP;
  RETURN substring(plan from pat);
END $$;
-- The bound without an offset becomes unknown on the next insert; the infinite one stays.
CREATE TABLE upstream_tstz_inf_t (c timestamp) USING ducklake;
INSERT INTO upstream_tstz_inf_t VALUES ('infinity'), ('1970-01-01');
ALTER TABLE upstream_tstz_inf_t ALTER COLUMN c TYPE timestamptz;
INSERT INTO upstream_tstz_inf_t VALUES ('2020-01-01 07:00:00+00');
SELECT (SELECT count(*) FROM upstream_tstz_inf_t WHERE c < timestamptz '2000-01-01 00:00:00+00') AS before,
       (SELECT count(*) FROM upstream_tstz_inf_t WHERE c > timestamptz '2000-01-01 00:00:00+00') AS after;
SELECT min(c), max(c) FROM upstream_tstz_inf_t;
-- The null count stays known.
SELECT * FROM ducklake.query($$
  SELECT (stats(c)).has_null, (stats(c)).has_no_null FROM pgducklake.public.upstream_tstz_inf_t LIMIT 1 $$);
SELECT upstream_tstz_inf_plan('SELECT count(*) FROM upstream_tstz_inf_t WHERE c IS NULL', 'Empty Result');
CREATE TABLE upstream_tstz_inf_n (c timestamp) USING ducklake;
INSERT INTO upstream_tstz_inf_n VALUES ('-infinity'), ('1970-01-01');
ALTER TABLE upstream_tstz_inf_n ALTER COLUMN c TYPE timestamptz;
INSERT INTO upstream_tstz_inf_n VALUES ('2020-01-01 07:00:00+00');
SELECT (SELECT count(*) FROM upstream_tstz_inf_n WHERE c < timestamptz '2000-01-01 00:00:00+00') AS before,
       (SELECT count(*) FROM upstream_tstz_inf_n WHERE c > timestamptz '2000-01-01 00:00:00+00') AS after;
SELECT min(c), max(c) FROM upstream_tstz_inf_n;
-- Inlined rows.
CREATE TABLE upstream_tstz_inf_i (c timestamp) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_tstz_inf_i'::regclass);
INSERT INTO upstream_tstz_inf_i VALUES ('infinity'), ('1970-01-01');
ALTER TABLE upstream_tstz_inf_i ALTER COLUMN c TYPE timestamptz;
INSERT INTO upstream_tstz_inf_i VALUES ('2020-01-01 07:00:00+00');
SELECT (SELECT count(*) FROM upstream_tstz_inf_i WHERE c < timestamptz '2000-01-01 00:00:00+00') AS before,
       min(c), max(c) FROM upstream_tstz_inf_i;
DROP FUNCTION upstream_tstz_inf_plan;
DROP TABLE upstream_tstz_inf_t;
DROP TABLE upstream_tstz_inf_n;
DROP TABLE upstream_tstz_inf_i;
RESET TimeZone;
