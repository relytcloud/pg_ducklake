-- Upstream: test/sql/stats/skip_stats_columns_errors.test
-- Skip: PostgreSQL has no GEOMETRY or STRUCT column types, and ducklake.set_option cannot pass a DuckDB list.
-- What skip_stats_columns refuses to skip.
\set VERBOSITY terse
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_skip_errors (id integer, s text) USING ducklake;
CALL ducklake.set_option('skip_stats_columns', 'nonexistent', 'upstream_skip_errors'::regclass);
CALL ducklake.set_option('skip_stats_columns', 'id');
-- A partition column needs its bounds to prune, so the two are refused in either order.
CREATE TABLE upstream_skip_errors_p (id integer, part integer) USING ducklake;
CALL ducklake.set_option('skip_stats_columns', 'part', 'upstream_skip_errors_p'::regclass);
CALL ducklake.set_partition('upstream_skip_errors_p'::regclass, 'part');
CALL ducklake.set_option('skip_stats_columns', NULL, 'upstream_skip_errors_p'::regclass);
CALL ducklake.set_partition('upstream_skip_errors_p'::regclass, 'part');
CALL ducklake.set_option('skip_stats_columns', 'part', 'upstream_skip_errors_p'::regclass);
-- Variant bounds live outside min/max, so skipping one would silently keep writing them.
CREATE TABLE upstream_skip_errors_v (id integer, v ducklake.variant) USING ducklake;
CALL ducklake.set_option('skip_stats_columns', 'v', 'upstream_skip_errors_v'::regclass);
SELECT count(*) FROM ducklake.ducklake_metadata m JOIN ducklake.ducklake_table t ON t.table_id = m.scope_id
WHERE m.key = 'skip_stats_columns' AND t.table_name = 'upstream_skip_errors_v' AND t.end_snapshot IS NULL;
-- A name is taken whole, so a comma in it needs no escaping.
CREATE TABLE upstream_skip_errors_commas ("a,b" integer, a integer, b integer) USING ducklake;
CALL ducklake.set_option('skip_stats_columns', 'a,b', 'upstream_skip_errors_commas'::regclass);
SELECT m.value FROM ducklake.ducklake_metadata m JOIN ducklake.ducklake_table t ON t.table_id = m.scope_id
WHERE m.key = 'skip_stats_columns' AND t.table_name = 'upstream_skip_errors_commas' AND t.end_snapshot IS NULL;
DROP TABLE upstream_skip_errors;
DROP TABLE upstream_skip_errors_p;
DROP TABLE upstream_skip_errors_v;
DROP TABLE upstream_skip_errors_commas;
