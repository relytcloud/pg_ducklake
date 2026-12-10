-- Upstream: test/sql/data_inlining/inlining_obstacle_log.test
-- Without a catalog-level data_inlining_row_limit the DuckDB session default applies.
DELETE FROM ducklake.ducklake_metadata WHERE key = 'data_inlining_row_limit' AND scope IS NULL;
CALL ducklake.recycle_ddb();
SELECT ducklake.raw_query($$ SET ducklake_default_data_inlining_row_limit = 0 $$);
-- row_id is a regular column on a 1.1 catalog; the obstacle here is an inlined data table that would exceed
-- PostgreSQL's 1600 columns
DO $$
BEGIN
  EXECUTE format('CREATE TABLE upstream_obstacle_t (%s) USING ducklake',
                 (SELECT string_agg('c' || i || ' integer', ', ' ORDER BY i) FROM generate_series(1, 1598) AS g(i)));
END $$;
CREATE TABLE upstream_obstacle_u (id integer, val bigint) USING ducklake;
SELECT ducklake.raw_query($$ SET ducklake_default_data_inlining_row_limit = 100 $$);
SELECT ducklake.raw_query($$ CALL enable_logging(level => 'warning') $$);
INSERT INTO upstream_obstacle_t (c1) VALUES (1);
INSERT INTO upstream_obstacle_u VALUES (1, 10);
SELECT (SELECT count(*) FROM ducklake.list_files('upstream_obstacle_t'::regclass)) AS t_files,
       (SELECT count(*) FROM ducklake.list_files('upstream_obstacle_u'::regclass)) AS u_files;
SELECT * FROM ducklake.query($$
  SELECT DISTINCT message FROM duckdb_logs WHERE message LIKE 'DuckLake writes the rows of table%'
$$);
SELECT ducklake.raw_query($$ CALL disable_logging() $$);
SELECT ducklake.raw_query($$ CALL truncate_duckdb_logs() $$);
SELECT ducklake.raw_query($$ RESET ducklake_default_data_inlining_row_limit $$);
DROP TABLE upstream_obstacle_t, upstream_obstacle_u;
CALL ducklake.set_option('data_inlining_row_limit', 0);
