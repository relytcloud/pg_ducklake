-- Upstream: test/sql/sorted_table/merge_adjacent_sorted_non_adjacent_parallel.test
CALL ducklake.set_option('data_inlining_row_limit', 0);
SELECT ducklake.raw_query($$ PRAGMA verify_parallelism $$);
CREATE TABLE upstream_merge_sort_par (id integer, k bigint) USING ducklake;
CALL ducklake.set_option('parquet_row_group_size', 2048, 'upstream_merge_sort_par'::regclass);
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_merge_sort_par' AND end_snapshot IS NULL \gset
CALL ducklake.set_sort('upstream_merge_sort_par'::regclass, 'k');
INSERT INTO upstream_merge_sort_par SELECT i, (i * 7919) % 100003 FROM generate_series(0, 19999) AS g(i);
INSERT INTO upstream_merge_sort_par SELECT i, i FROM generate_series(20000, 20009) AS g(i);
INSERT INTO upstream_merge_sort_par SELECT i, (i * 7919) % 100003 FROM generate_series(20010, 39999) AS g(i);
-- dropping the middle file leaves the other two files non-adjacent
DELETE FROM upstream_merge_sort_par WHERE id BETWEEN 20000 AND 20009;
CREATE TEMP TABLE upstream_merge_sort_par_before AS
SELECT ducklake.rowid() AS rid, id, k FROM upstream_merge_sort_par;
SELECT r['files_processed']::bigint AS files_processed
FROM ducklake.merge_adjacent_files('upstream_merge_sort_par'::regclass) AS r;
SELECT count(*) AS out_of_order
FROM (SELECT k, lag(k) OVER (PARTITION BY fn ORDER BY frn) AS prev
      FROM (SELECT k, ducklake.filename() AS fn, ducklake.file_row_number() AS frn FROM upstream_merge_sort_par) AS x) AS y
WHERE k < prev;
SELECT count(*) AS total, count(DISTINCT fn) AS files
FROM (SELECT ducklake.filename() AS fn FROM upstream_merge_sort_par) AS x;
SELECT count(*) AS changed_rows
FROM (SELECT ducklake.rowid() AS rid, id, k FROM upstream_merge_sort_par
      EXCEPT ALL SELECT * FROM upstream_merge_sort_par_before) AS x;
SELECT ducklake.raw_query($$ PRAGMA disable_verify_parallelism $$);
DROP TABLE upstream_merge_sort_par_before;
DROP TABLE upstream_merge_sort_par;
DELETE FROM ducklake.ducklake_metadata WHERE scope = 'table' AND scope_id = :tid;
