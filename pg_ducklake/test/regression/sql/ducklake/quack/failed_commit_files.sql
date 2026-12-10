-- Upstream: test/sql/quack/failed_commit_files.test
-- A commit that fails before it reaches the metadata removes the files it wrote.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_failed_commit_files (k integer, v integer) USING ducklake;
INSERT INTO upstream_failed_commit_files VALUES (1, 1), (2, 2);
SELECT ducklake.raw_query($$
    SET VARIABLE upstream_table_glob = (
        SELECT regexp_replace(data_file, '[^/]*$', '') || '**'
        FROM ducklake_list_files('pgducklake', 'upstream_failed_commit_files', schema => 'public'))
$$);
SELECT r['n']::bigint AS files_before
FROM ducklake.query($$ SELECT count(*) AS n FROM glob(getvariable('upstream_table_glob')) $$) AS r \gset

CALL ducklake.set_option('require_commit_message', true);
INSERT INTO upstream_failed_commit_files SELECT i, i FROM generate_series(0, 999) AS g(i);
UPDATE upstream_failed_commit_files SET v = 5 WHERE k = 1;
CALL ducklake.set_option('require_commit_message', false);

SELECT r['n']::bigint = :files_before AS failed_commit_files_removed
FROM ducklake.query($$ SELECT count(*) AS n FROM glob(getvariable('upstream_table_glob')) $$) AS r;
SELECT * FROM upstream_failed_commit_files ORDER BY k;

SELECT ducklake.raw_query($$ RESET VARIABLE upstream_table_glob $$);
DROP TABLE upstream_failed_commit_files;
