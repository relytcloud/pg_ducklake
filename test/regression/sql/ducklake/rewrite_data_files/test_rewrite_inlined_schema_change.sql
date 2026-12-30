-- Upstream: test/sql/rewrite_data_files/test_rewrite_inlined_schema_change.test
-- rewrite_data_files folds inlined data into the table stats as the scan reads it.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CALL ducklake.set_option('rewrite_delete_threshold', 0);
-- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
CREATE FUNCTION upstream_rewrite_inl_plan(q text, pat text) RETURNS text LANGUAGE plpgsql AS $$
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

CREATE TABLE upstream_rewrite_inl_t (id integer, v integer) USING ducklake;
INSERT INTO upstream_rewrite_inl_t SELECT i, i FROM generate_series(0, 19) AS g(i);
INSERT INTO upstream_rewrite_inl_t VALUES (1000, 1);
ALTER TABLE upstream_rewrite_inl_t ADD COLUMN w integer;
INSERT INTO upstream_rewrite_inl_t VALUES (2000, 2, 7);
DELETE FROM upstream_rewrite_inl_t WHERE id = 5;
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.rewrite_data_files('upstream_rewrite_inl_t'::regclass) AS r;
SELECT count(*), sum(id), sum(v), sum(w) FROM upstream_rewrite_inl_t;

-- A renamed column is read from the older inlined table by its old name.
CREATE TABLE upstream_rewrite_inl_r (id integer, v integer) USING ducklake;
INSERT INTO upstream_rewrite_inl_r SELECT i, i FROM generate_series(0, 19) AS g(i);
INSERT INTO upstream_rewrite_inl_r VALUES (1000, 100);
ALTER TABLE upstream_rewrite_inl_r RENAME v TO x;
INSERT INTO upstream_rewrite_inl_r VALUES (2000, -1);
DELETE FROM upstream_rewrite_inl_r WHERE id = 0;
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.rewrite_data_files('upstream_rewrite_inl_r'::regclass) AS r;
SELECT min(x), max(x) FROM upstream_rewrite_inl_r;
SELECT upstream_rewrite_inl_plan(
  'SELECT min(x), max(x) FROM upstream_rewrite_inl_r', 'Table Scan') IS NULL AS folded;

-- Swap two column names, so the older inlined table has both names for other columns.
CREATE TABLE upstream_rewrite_inl_s (a integer, b integer) USING ducklake;
INSERT INTO upstream_rewrite_inl_s SELECT i, i FROM generate_series(0, 19) AS g(i);
INSERT INTO upstream_rewrite_inl_s VALUES (1000, 1);
BEGIN;
ALTER TABLE upstream_rewrite_inl_s RENAME a TO c;
ALTER TABLE upstream_rewrite_inl_s RENAME b TO a;
ALTER TABLE upstream_rewrite_inl_s RENAME c TO b;
COMMIT;
INSERT INTO upstream_rewrite_inl_s VALUES (2, 3);
DELETE FROM upstream_rewrite_inl_s WHERE b = 5;
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.rewrite_data_files('upstream_rewrite_inl_s'::regclass) AS r;
SELECT b, a FROM upstream_rewrite_inl_s WHERE b = 1000;
SELECT max(b), max(a) FROM upstream_rewrite_inl_s;

-- The bounds of an older real inlined table do not read back exactly as double precision.
CREATE TABLE upstream_rewrite_inl_f (id integer, v real) USING ducklake;
INSERT INTO upstream_rewrite_inl_f VALUES (1000, 0.1);
ALTER TABLE upstream_rewrite_inl_f ALTER COLUMN v TYPE double precision;
INSERT INTO upstream_rewrite_inl_f SELECT i, 0 FROM generate_series(0, 19) AS g(i);
INSERT INTO upstream_rewrite_inl_f VALUES (2000, 0.05);
DELETE FROM upstream_rewrite_inl_f WHERE id = 5;
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.rewrite_data_files('upstream_rewrite_inl_f'::regclass) AS r;
SELECT id FROM upstream_rewrite_inl_f WHERE v > 0.1;

-- Inlined values are read with their type.
CREATE TABLE upstream_rewrite_inl_c (id integer, d double precision, s text) USING ducklake;
INSERT INTO upstream_rewrite_inl_c SELECT i, i, 'a' || i FROM generate_series(0, 19) AS g(i);
INSERT INTO upstream_rewrite_inl_c VALUES (1000, 9.5, U&'z\00E9'), (1001, 100.5, U&'\00E9');
DELETE FROM upstream_rewrite_inl_c WHERE id = 5;
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.rewrite_data_files('upstream_rewrite_inl_c'::regclass) AS r;
SELECT id FROM upstream_rewrite_inl_c WHERE s = U&'\00E9';
SELECT min(d), max(d) FROM upstream_rewrite_inl_c;

DROP FUNCTION upstream_rewrite_inl_plan;
DROP TABLE upstream_rewrite_inl_t, upstream_rewrite_inl_r, upstream_rewrite_inl_s, upstream_rewrite_inl_f,
           upstream_rewrite_inl_c;
CALL ducklake.set_option('rewrite_delete_threshold', 0.95);
CALL ducklake.set_option('data_inlining_row_limit', 0);
