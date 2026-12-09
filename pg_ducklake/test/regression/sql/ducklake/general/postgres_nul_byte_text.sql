-- Upstream: test/sql/general/postgres_nul_byte_text.test
-- Text with a NUL byte, which PostgreSQL cannot store, is rejected with a clear error.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_nul_byte (v text, i integer) USING ducklake;
CALL ducklake.set_partition('upstream_nul_byte'::regclass, 'v');
SELECT value AS data_path FROM ducklake.options() WHERE option_name = 'data_path' \gset
SELECT format('SELECT count(*) AS n FROM glob(%L)', :'data_path' || 'public/upstream_nul_byte/**/*.parquet') AS glob_query \gset
SELECT r['n']::bigint AS files_before FROM ducklake.query(:'glob_query') AS r \gset

INSERT INTO upstream_nul_byte VALUES ('p' || chr(0) || 'q', 1);
INSERT INTO upstream_nul_byte VALUES ('pq', 2);

BEGIN;
SELECT ducklake.raw_query($$ CALL ducklake_set_commit_message('pgducklake', 'au' || chr(0) || 'thor', 'msg') $$);
INSERT INTO upstream_nul_byte VALUES ('r', 3);
COMMIT;
ROLLBACK;

BEGIN;
SELECT ducklake.raw_query($$ CALL ducklake_set_commit_message('pgducklake', 'author', 'msg', extra_info => chr(0)) $$);
INSERT INTO upstream_nul_byte VALUES ('s', 4);
COMMIT;
ROLLBACK;

SELECT ducklake.raw_query($$
    CREATE TABLE pgducklake.public.upstream_nul_byte_pivoted AS
    PIVOT (SELECT 'a' || chr(0) AS k, 1 AS v) ON k USING sum(v)
$$);

SELECT v, i FROM upstream_nul_byte ORDER BY i;
-- The files of the failed commits are removed.
SELECT r['n']::bigint - :files_before AS files_added FROM ducklake.query(:'glob_query') AS r;

DROP TABLE upstream_nul_byte;
