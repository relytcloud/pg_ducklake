-- Upstream: test/sql/stats/skip_stats_columns_null.test
-- Setting skip_stats_columns to NULL clears the option.
CREATE TABLE upstream_skip_null (id integer, s text) USING ducklake;
CALL ducklake.set_option('skip_stats_columns', 's', 'upstream_skip_null'::regclass);
SELECT option_name, value FROM ducklake.options()
WHERE scope = 'TABLE' AND scope_entry = 'public.upstream_skip_null';
CALL ducklake.set_option('skip_stats_columns', NULL, 'upstream_skip_null'::regclass);
SELECT option_name, value = '' AS cleared FROM ducklake.options()
WHERE scope = 'TABLE' AND scope_entry = 'public.upstream_skip_null';
DROP TABLE upstream_skip_null;
