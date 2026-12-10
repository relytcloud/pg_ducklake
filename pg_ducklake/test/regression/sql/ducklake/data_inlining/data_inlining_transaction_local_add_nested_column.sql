-- Upstream: test/sql/data_inlining/data_inlining_transaction_local_add_nested_column.test
-- Covers the LIST and scalar-default cases; STRUCT, MAP and VARIANT columns have no PostgreSQL DDL spelling.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_tl_add_nested (k integer) USING ducklake;
CREATE FUNCTION upstream_tl_add_nested_stats(col text)
RETURNS TABLE (contains_null boolean, min_value text, max_value text)
LANGUAGE sql AS $$
  SELECT s.contains_null, s.min_value::text, s.max_value::text
  FROM ducklake.ducklake_table t
  JOIN ducklake.ducklake_column c ON c.table_id = t.table_id AND c.end_snapshot IS NULL
  JOIN ducklake.ducklake_table_column_stats s ON s.table_id = c.table_id AND s.column_id = c.column_id
  WHERE t.table_name = 'upstream_tl_add_nested' AND t.end_snapshot IS NULL AND c.column_name = col
$$;

-- a list
BEGIN;
INSERT INTO upstream_tl_add_nested VALUES (1);
ALTER TABLE upstream_tl_add_nested ADD COLUMN l integer[];
INSERT INTO upstream_tl_add_nested SELECT 2, ARRAY[3];
COMMIT;
SELECT k, l FROM upstream_tl_add_nested ORDER BY k;
-- the table stats of the list elements come from the merged inlined stats
SELECT min_value, max_value FROM upstream_tl_add_nested_stats('element');

-- a scalar with a default, also written as NULL
BEGIN;
INSERT INTO upstream_tl_add_nested SELECT 3, ARRAY[4, 5];
ALTER TABLE upstream_tl_add_nested ADD COLUMN d integer DEFAULT 7;
INSERT INTO upstream_tl_add_nested SELECT 4, ARRAY[]::integer[], 8;
INSERT INTO upstream_tl_add_nested VALUES (5, NULL, NULL);
COMMIT;
SELECT k, l, d FROM upstream_tl_add_nested ORDER BY k;
SELECT * FROM upstream_tl_add_nested_stats('d');

-- an UPDATE of one of two inlined rows as the second write
BEGIN;
INSERT INTO upstream_tl_add_nested SELECT g, ARRAY[g], 9 FROM generate_series(6, 7) AS s(g);
ALTER TABLE upstream_tl_add_nested ADD COLUMN n integer[];
UPDATE upstream_tl_add_nested SET n = ARRAY[2] WHERE k = 6;
COMMIT;
SELECT k, n FROM upstream_tl_add_nested WHERE k >= 5 ORDER BY k;
SELECT count(*) AS data_files FROM ducklake.list_files('upstream_tl_add_nested'::regclass);

-- the flushed file keeps the rows
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_tl_add_nested'::regclass) AS r;
SELECT k, l, d, n FROM upstream_tl_add_nested ORDER BY k;

DROP TABLE upstream_tl_add_nested;
DROP FUNCTION upstream_tl_add_nested_stats(text);
CALL ducklake.set_option('data_inlining_row_limit', 0);
