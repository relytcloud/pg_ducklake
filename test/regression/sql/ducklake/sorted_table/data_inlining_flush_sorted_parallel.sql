-- Upstream: test/sql/sorted_table/data_inlining_flush_sorted_parallel.test
CALL ducklake.set_option('data_inlining_row_limit', 20000);
SELECT ducklake.raw_query($$ PRAGMA verify_parallelism $$);
CREATE TABLE upstream_flush_sort_par (id integer, k bigint) USING ducklake;
CALL ducklake.set_sort('upstream_flush_sort_par'::regclass, 'k');
INSERT INTO upstream_flush_sort_par SELECT i, (i * 7919) % 10007 FROM generate_series(0, 19999) AS g(i);
SELECT count(*) AS data_files FROM ducklake.list_files('upstream_flush_sort_par'::regclass);
DELETE FROM upstream_flush_sort_par WHERE id % 10 = 3;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_flush_sort_par'::regclass) AS r;
SELECT count(*), count(*) FILTER (WHERE id % 10 = 3) FROM upstream_flush_sort_par;
SELECT count(*) AS out_of_order
FROM (SELECT k, lag(k) OVER (PARTITION BY fn ORDER BY frn) AS prev
      FROM (SELECT k, ducklake.filename() AS fn, ducklake.file_row_number() AS frn FROM upstream_flush_sort_par) AS x) AS y
WHERE k < prev;
SELECT ducklake.raw_query($$ PRAGMA disable_verify_parallelism $$);
DROP TABLE upstream_flush_sort_par;
CALL ducklake.set_option('data_inlining_row_limit', 0);
