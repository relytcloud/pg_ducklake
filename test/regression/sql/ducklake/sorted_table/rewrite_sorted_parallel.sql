-- Upstream: test/sql/sorted_table/rewrite_sorted_parallel.test
CALL ducklake.set_option('data_inlining_row_limit', 0);
SELECT ducklake.raw_query($$ PRAGMA verify_parallelism $$);
CREATE TABLE upstream_rewrite_sort_par (id integer, k bigint) USING ducklake;
CALL ducklake.set_option('parquet_row_group_size', 2048, 'upstream_rewrite_sort_par'::regclass);
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_rewrite_sort_par' AND end_snapshot IS NULL \gset
CALL ducklake.set_sort('upstream_rewrite_sort_par'::regclass, 'k');
INSERT INTO upstream_rewrite_sort_par SELECT i, (i * 7919) % 100003 FROM generate_series(0, 39999) AS g(i);
DELETE FROM upstream_rewrite_sort_par WHERE id % 10 = 3;
SELECT ducklake.raw_query($$
  CALL ducklake_rewrite_data_files('pgducklake', 'upstream_rewrite_sort_par', schema => 'public', delete_threshold => 0)
$$);
SELECT count(*), count(DISTINCT fn) AS files
FROM (SELECT ducklake.filename() AS fn FROM upstream_rewrite_sort_par) AS x;
SELECT count(*) AS active_delete_files FROM ducklake.ducklake_delete_file WHERE table_id = :tid AND end_snapshot IS NULL;
-- the rewritten file must be in sorted order
SELECT count(*) AS out_of_order
FROM (SELECT k, lag(k) OVER (ORDER BY frn) AS prev
      FROM (SELECT k, ducklake.file_row_number() AS frn FROM upstream_rewrite_sort_par) AS x) AS y
WHERE k < prev;
SELECT ducklake.raw_query($$ PRAGMA disable_verify_parallelism $$);
DROP TABLE upstream_rewrite_sort_par;
DELETE FROM ducklake.ducklake_metadata WHERE scope = 'table' AND scope_id = :tid;
