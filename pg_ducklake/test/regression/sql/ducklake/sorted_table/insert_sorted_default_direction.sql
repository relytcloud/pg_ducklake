-- Upstream: test/sql/sorted_table/insert_sorted_default_direction.test
CALL ducklake.set_option('data_inlining_row_limit', 0);
BEGIN;
CREATE TABLE upstream_insert_sort_default_dir ("date" date, value real) USING ducklake;
CALL ducklake.set_sort('upstream_insert_sort_default_dir'::regclass, '"date"');
INSERT INTO upstream_insert_sort_default_dir
SELECT d, 0.0 FROM (
  SELECT (TIMESTAMP '2011-01-03' + i * INTERVAL '1 day')::date AS d FROM generate_series(0, 19) AS g(i)
  UNION ALL
  SELECT (TIMESTAMP '2025-10-20' + i * INTERVAL '1 day')::date AS d FROM generate_series(0, 19) AS g(i)
) AS src ORDER BY d;
COMMIT;
SELECT direction FROM ducklake.get_sort('upstream_insert_sort_default_dir'::regclass);
SELECT "date" FROM upstream_insert_sort_default_dir ORDER BY ducklake.rowid() LIMIT 1;
DROP TABLE upstream_insert_sort_default_dir;
