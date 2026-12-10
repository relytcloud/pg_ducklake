-- Upstream: test/sql/issues/issue_1298_transform_partition_stats.test
-- Transformed hive partition values are not recorded as statistics of the source column.
CALL ducklake.set_option('data_inlining_row_limit', 0);
SET DATESTYLE TO 'ISO, YMD';
-- The source column of a year partition is missing from the file.
CREATE TABLE upstream_issue_1298_t (id integer, dt date) USING ducklake;
CALL ducklake.set_partition('upstream_issue_1298_t'::regclass, 'year(dt)');
SELECT ducklake.raw_query($$
    COPY (SELECT 1 AS id, 2024 AS year) TO '/tmp/pg_ducklake_testdata/upstream_issue_1298_t'
    (FORMAT parquet, PARTITION_BY ('year'), OVERWRITE)
$$);
SELECT ducklake.raw_query($$
    CALL ducklake_add_data_files('pgducklake', 'upstream_issue_1298_t',
        '/tmp/pg_ducklake_testdata/upstream_issue_1298_t/year=2024/*.parquet', schema => 'public', allow_missing => true)
$$);
SELECT count(*) FROM upstream_issue_1298_t WHERE dt IS NULL;
INSERT INTO upstream_issue_1298_t VALUES (2, DATE '2024-05-05');
SELECT id, dt FROM upstream_issue_1298_t ORDER BY id;
SELECT count(*) FROM upstream_issue_1298_t WHERE dt = DATE '2024-05-05';
-- The source column is both an identity and a year partition.
CREATE TABLE upstream_issue_1298_p (id integer, dt date) USING ducklake;
CALL ducklake.set_partition('upstream_issue_1298_p'::regclass, 'dt', 'year(dt)');
SELECT ducklake.raw_query($$
    COPY (SELECT 1 AS id, DATE '2024-06-15' AS dt, 2024 AS year) TO '/tmp/pg_ducklake_testdata/upstream_issue_1298_p'
    (FORMAT parquet, PARTITION_BY ('dt', 'year'), OVERWRITE)
$$);
SELECT ducklake.raw_query($$
    CALL ducklake_add_data_files('pgducklake', 'upstream_issue_1298_p',
        '/tmp/pg_ducklake_testdata/upstream_issue_1298_p/dt=2024-06-15/year=2024/*.parquet', schema => 'public')
$$);
SELECT count(*) FROM upstream_issue_1298_p WHERE dt = DATE '2024-06-15';
-- A missing source column reads as its default.
CREATE TABLE upstream_issue_1298_d (id integer) USING ducklake;
ALTER TABLE upstream_issue_1298_d ADD COLUMN dt date DEFAULT '2024-02-02';
CALL ducklake.set_partition('upstream_issue_1298_d'::regclass, 'year(dt)');
SELECT ducklake.raw_query($$
    COPY (SELECT 1 AS id, 2024 AS year) TO '/tmp/pg_ducklake_testdata/upstream_issue_1298_d'
    (FORMAT parquet, PARTITION_BY ('year'), OVERWRITE)
$$);
SELECT ducklake.raw_query($$
    CALL ducklake_add_data_files('pgducklake', 'upstream_issue_1298_d',
        '/tmp/pg_ducklake_testdata/upstream_issue_1298_d/year=2024/*.parquet', schema => 'public', allow_missing => true)
$$);
SELECT count(*) FROM upstream_issue_1298_d WHERE dt = DATE '2024-02-02';
DROP TABLE upstream_issue_1298_t;
DROP TABLE upstream_issue_1298_p;
DROP TABLE upstream_issue_1298_d;
RESET DATESTYLE;
