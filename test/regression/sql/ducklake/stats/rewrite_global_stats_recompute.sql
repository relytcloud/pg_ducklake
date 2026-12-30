-- Upstream: test/sql/stats/rewrite_global_stats_recompute.test
-- rewrite_data_files recomputes the global stats of tables with dropped columns, NaN flags, and inlined data.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE FUNCTION upstream_rewrite_recompute_bounds(tbl text) RETURNS TABLE (column_name text, min_value text, max_value text)
LANGUAGE sql AS $$
  SELECT c.column_name::text, s.min_value::text, s.max_value::text
  FROM ducklake.ducklake_table_column_stats s
  JOIN ducklake.ducklake_table t USING (table_id)
  JOIN ducklake.ducklake_column c USING (table_id, column_id)
  WHERE t.table_name = tbl AND t.end_snapshot IS NULL AND c.end_snapshot IS NULL
  ORDER BY c.column_id
$$;
-- The file that is not rewritten still has stats of a dropped column listed in skip_stats_columns.
CREATE TABLE upstream_rewrite_recompute_dropped (i integer, d double precision, gone integer) USING ducklake;
CALL ducklake.set_option('rewrite_delete_threshold', 0, 'upstream_rewrite_recompute_dropped'::regclass);
INSERT INTO upstream_rewrite_recompute_dropped SELECT i, i / 2.0, i FROM generate_series(0, 99) AS g(i);
CALL ducklake.set_option('skip_stats_columns', 'gone', 'upstream_rewrite_recompute_dropped'::regclass);
ALTER TABLE upstream_rewrite_recompute_dropped DROP COLUMN gone;
INSERT INTO upstream_rewrite_recompute_dropped SELECT i, i / 2.0 FROM generate_series(100, 199) AS g(i);
DELETE FROM upstream_rewrite_recompute_dropped WHERE i >= 150;
SELECT * FROM ducklake.rewrite_data_files('upstream_rewrite_recompute_dropped'::regclass);
SELECT min(i), max(i), count(*), min(d), max(d) FROM upstream_rewrite_recompute_dropped;
SELECT b.column_name, b.min_value::float8, b.max_value::float8, s.contains_nan
FROM upstream_rewrite_recompute_bounds('upstream_rewrite_recompute_dropped') b
JOIN ducklake.ducklake_column c ON c.column_name = b.column_name AND c.end_snapshot IS NULL
JOIN ducklake.ducklake_table t ON t.table_id = c.table_id AND t.end_snapshot IS NULL
  AND t.table_name = 'upstream_rewrite_recompute_dropped'
JOIN ducklake.ducklake_table_column_stats s ON s.table_id = c.table_id AND s.column_id = c.column_id
ORDER BY b.column_name;
-- Inlined rows with a column that has no exact inlined bounds keep the existing stats.
CREATE TABLE upstream_rewrite_recompute_blobs (i integer, b bytea) USING ducklake;
CALL ducklake.set_option('rewrite_delete_threshold', 0, 'upstream_rewrite_recompute_blobs'::regclass);
INSERT INTO upstream_rewrite_recompute_blobs SELECT i, i::text::bytea FROM generate_series(0, 99) AS g(i);
INSERT INTO upstream_rewrite_recompute_blobs VALUES (1000, 'x');
DELETE FROM upstream_rewrite_recompute_blobs WHERE i < 50;
SELECT * FROM ducklake.rewrite_data_files('upstream_rewrite_recompute_blobs'::regclass);
SELECT min(i), max(i), count(*) FROM upstream_rewrite_recompute_blobs;
-- An inlined table of an older schema version without live rows adds nothing to the bounds.
CREATE TABLE upstream_rewrite_recompute_inl (i integer, j integer) USING ducklake;
CALL ducklake.set_option('rewrite_delete_threshold', 0, 'upstream_rewrite_recompute_inl'::regclass);
INSERT INTO upstream_rewrite_recompute_inl SELECT i, i FROM generate_series(0, 99) AS g(i);
INSERT INTO upstream_rewrite_recompute_inl VALUES (1000, 1), (1001, 2);
DELETE FROM upstream_rewrite_recompute_inl WHERE i >= 1000;
SELECT * FROM ducklake.flush_inlined_data('upstream_rewrite_recompute_inl'::regclass);
ALTER TABLE upstream_rewrite_recompute_inl DROP COLUMN j;
INSERT INTO upstream_rewrite_recompute_inl VALUES (2000), (2001);
DELETE FROM upstream_rewrite_recompute_inl WHERE i < 50;
SELECT * FROM ducklake.rewrite_data_files('upstream_rewrite_recompute_inl'::regclass);
SELECT min(i), max(i), count(*) FROM upstream_rewrite_recompute_inl;
SELECT * FROM upstream_rewrite_recompute_bounds('upstream_rewrite_recompute_inl');
DROP FUNCTION upstream_rewrite_recompute_bounds;
DROP TABLE upstream_rewrite_recompute_dropped;
DROP TABLE upstream_rewrite_recompute_blobs;
DROP TABLE upstream_rewrite_recompute_inl;
CALL ducklake.set_option('data_inlining_row_limit', 0);
