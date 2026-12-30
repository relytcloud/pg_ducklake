-- Upstream: test/sql/data_inlining/set_inlining_limit_before_create.test
-- Without a catalog-level data_inlining_row_limit the DuckDB session default applies.
DELETE FROM ducklake.ducklake_metadata WHERE key = 'data_inlining_row_limit' AND scope IS NULL;
CALL ducklake.recycle_ddb();
CREATE FUNCTION upstream_limit_create_inlined()
RETURNS TABLE (table_name text, inlined_tables bigint) LANGUAGE sql AS $$
  SELECT t.table_name::text, count(d.table_id)
  FROM ducklake.ducklake_table t LEFT JOIN ducklake.ducklake_inlined_data_tables d USING (table_id)
  WHERE t.table_name LIKE 'upstream_limit_create%' AND t.end_snapshot IS NULL GROUP BY 1 ORDER BY 1
$$;
SELECT ducklake.raw_query($$ SET ducklake_default_data_inlining_row_limit = 0 $$);
CREATE TABLE upstream_limit_create_1 (pk integer, val text) USING ducklake;
SELECT * FROM upstream_limit_create_inlined();
INSERT INTO upstream_limit_create_1 VALUES (1, 'a');
CREATE TABLE upstream_limit_create_ctas USING ducklake AS SELECT 2 AS pk;
SELECT * FROM upstream_limit_create_inlined();
SELECT pk, ducklake.filename() LIKE 'ducklake_inlined%' AS inlined FROM upstream_limit_create_1;
SELECT pk, ducklake.filename() LIKE 'ducklake_inlined%' AS inlined FROM upstream_limit_create_ctas;
SELECT ducklake.raw_query($$ SET ducklake_default_data_inlining_row_limit = 10 $$);
CREATE TABLE upstream_limit_create_2 (pk integer, val text) USING ducklake;
SELECT * FROM upstream_limit_create_inlined();
-- Enabling inlining lazily creates backing storage for the existing table.
INSERT INTO upstream_limit_create_1 VALUES (3, 'b');
SELECT pk, ducklake.filename() LIKE 'ducklake_inlined%' AS inlined FROM upstream_limit_create_1 ORDER BY pk;
SELECT * FROM upstream_limit_create_inlined();
-- An explicit catalog option takes precedence over the default setting.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_limit_create_3 (pk integer) USING ducklake;
SELECT * FROM upstream_limit_create_inlined();
SELECT ducklake.raw_query($$ SET ducklake_default_data_inlining_row_limit = 0 $$);
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_limit_create_4 (pk integer) USING ducklake;
SELECT * FROM upstream_limit_create_inlined();
SELECT ducklake.raw_query($$ RESET ducklake_default_data_inlining_row_limit $$);
DROP TABLE upstream_limit_create_1, upstream_limit_create_2, upstream_limit_create_3,
           upstream_limit_create_4, upstream_limit_create_ctas;
DROP FUNCTION upstream_limit_create_inlined();
CALL ducklake.set_option('data_inlining_row_limit', 0);
