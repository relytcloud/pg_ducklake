-- Upstream: test/sql/issues/issue_1442_nan_bounded_pruning.test
-- Float filters that no NaN satisfies prune files whether or not they hold NaN.
CALL ducklake.set_option('data_inlining_row_limit', 0);
-- Runs twice: the first EXPLAIN ANALYZE of a session is not analyzed.
CREATE FUNCTION upstream_issue_1442_files_read(q text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE line text; plan text;
BEGIN
  FOR i IN 1..2 LOOP
    plan := '';
    FOR line IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) ' || q LOOP
      plan := plan || line || E'\n';
    END LOOP;
  END LOOP;
  RETURN substring(plan from 'Total Files Read: \d+');
END $$;
CREATE TABLE upstream_issue_1442_t (x double precision) USING ducklake;
SELECT ducklake.raw_query($$
    COPY (SELECT range::DOUBLE AS x FROM range(0, 10)) TO '/tmp/pg_ducklake_testdata/upstream_issue_1442_f0.parquet'
$$);
SELECT ducklake.raw_query($$
    COPY (SELECT range::DOUBLE AS x FROM range(10, 20)) TO '/tmp/pg_ducklake_testdata/upstream_issue_1442_f1.parquet'
$$);
SELECT ducklake.raw_query($$
    COPY (SELECT range::DOUBLE AS x FROM range(20, 30)) TO '/tmp/pg_ducklake_testdata/upstream_issue_1442_f2.parquet'
$$);
SELECT ducklake.raw_query($$
    CALL ducklake_add_data_files('pgducklake', 'upstream_issue_1442_t',
        '/tmp/pg_ducklake_testdata/upstream_issue_1442_f[012].parquet', schema => 'public')
$$);
-- The NaN status of added files is unknown, but the upper bound excludes NaN.
SELECT upstream_issue_1442_files_read('SELECT count(*) FROM upstream_issue_1442_t WHERE x BETWEEN 12 AND 14');
SELECT count(*) FROM upstream_issue_1442_t WHERE x BETWEEN 12 AND 14;
-- A NaN would match, so files with unknown NaN status are kept.
SELECT upstream_issue_1442_files_read('SELECT count(*) FROM upstream_issue_1442_t WHERE x >= 22');
-- A file of NULLs holds no NaN either.
SELECT ducklake.raw_query($$
    COPY (SELECT NULL::DOUBLE AS x) TO '/tmp/pg_ducklake_testdata/upstream_issue_1442_null.parquet'
$$);
SELECT ducklake.raw_query($$
    CALL ducklake_add_data_files('pgducklake', 'upstream_issue_1442_t',
        '/tmp/pg_ducklake_testdata/upstream_issue_1442_null.parquet', schema => 'public')
$$);
SELECT upstream_issue_1442_files_read('SELECT count(*) FROM upstream_issue_1442_t WHERE x IS NOT NULL');
SELECT count(*) FROM upstream_issue_1442_t WHERE x IS NOT NULL;

CREATE TABLE upstream_issue_1442_double (x double precision) USING ducklake;
INSERT INTO upstream_issue_1442_double VALUES (1), (2), ('NaN');
INSERT INTO upstream_issue_1442_double VALUES (10), (11);
-- The first file holds NaN, but no NaN satisfies the filter.
SELECT upstream_issue_1442_files_read('SELECT count(*) FROM upstream_issue_1442_double WHERE x > 5 AND x <= 15');
SELECT count(*) FROM upstream_issue_1442_double WHERE x > 5 AND x <= 15;
SELECT count(*) FROM upstream_issue_1442_double WHERE x > 5;
SELECT count(*) FROM upstream_issue_1442_double WHERE x = 'NaN'::double precision;

CREATE TABLE upstream_issue_1442_real (x real) USING ducklake;
INSERT INTO upstream_issue_1442_real VALUES (1), (2), ('NaN');
INSERT INTO upstream_issue_1442_real VALUES (10), (11);
SELECT upstream_issue_1442_files_read('SELECT count(*) FROM upstream_issue_1442_real WHERE x > 5::real AND x <= 15::real');
SELECT count(*) FROM upstream_issue_1442_real WHERE x > 5::real AND x <= 15::real;
SELECT count(*) FROM upstream_issue_1442_real WHERE x > 5::real;
SELECT count(*) FROM upstream_issue_1442_real WHERE x = 'NaN'::real;
DROP FUNCTION upstream_issue_1442_files_read;
DROP TABLE upstream_issue_1442_t;
DROP TABLE upstream_issue_1442_double;
DROP TABLE upstream_issue_1442_real;
