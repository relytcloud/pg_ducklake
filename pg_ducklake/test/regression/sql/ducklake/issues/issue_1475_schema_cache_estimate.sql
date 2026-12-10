-- Upstream: test/sql/issues/issue_1475_schema_cache_estimate.test
-- A cached catalog accounts for the memory of its columns, defaults and comments.
-- Upstream compares several attached lakes; here each size is a delta within the one lake.
CREATE FUNCTION upstream_issue_1475_cache() RETURNS bigint LANGUAGE sql AS $$
    SELECT r['memory_usage_bytes']::bigint
    FROM ducklake.query('SELECT memory_usage_bytes FROM duckdb_memory() WHERE tag = ''OBJECT_CACHE''') AS r
$$;
SELECT format('CREATE TABLE upstream_issue_1475_wide (%s) USING ducklake',
              string_agg(format('c%s bigint', i), ', ' ORDER BY i)) AS create_wide
FROM generate_series(0, 999) AS i \gset
:create_wide;
-- Loads the catalog into the schema cache.
SELECT count(*) FROM upstream_issue_1475_wide;
SELECT upstream_issue_1475_cache() / 1000 >= 500 AS wide_table_counted;
DROP TABLE upstream_issue_1475_wide;

-- A default whose expression tree has many literal nodes is counted.
CREATE TABLE upstream_issue_1475_plain (s text) USING ducklake;
SELECT count(*) FROM upstream_issue_1475_plain;
SELECT upstream_issue_1475_cache() AS cache_before \gset
DROP TABLE upstream_issue_1475_plain;
CREATE TABLE upstream_issue_1475_default_tree (s text DEFAULT (
    'c00' || 'c01' || 'c02' || 'c03' || 'c04' || 'c05' || 'c06' || 'c07' || 'c08' || 'c09' ||
    'c10' || 'c11' || 'c12' || 'c13' || 'c14' || 'c15' || 'c16' || 'c17' || 'c18' || 'c19' ||
    'c20' || 'c21' || 'c22' || 'c23' || 'c24' || 'c25' || 'c26' || 'c27' || 'c28' || 'c29' ||
    'c30' || 'c31' || 'c32' || 'c33' || 'c34' || 'c35' || 'c36' || 'c37' || 'c38' || 'c39')) USING ducklake;
SELECT count(*) FROM upstream_issue_1475_default_tree;
SELECT upstream_issue_1475_cache() - :cache_before >= 10000 AS default_tree_counted;
DROP TABLE upstream_issue_1475_default_tree;

-- The payload of a column comment is counted.
CREATE TABLE upstream_issue_1475_comment (a integer) USING ducklake;
SELECT count(*) FROM upstream_issue_1475_comment;
SELECT upstream_issue_1475_cache() AS cache_before_comment \gset
COMMENT ON COLUMN upstream_issue_1475_comment.a IS 'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc';
SELECT count(*) FROM upstream_issue_1475_comment;
SELECT upstream_issue_1475_cache() > :cache_before_comment AS comment_counted;
DROP TABLE upstream_issue_1475_comment;
DROP FUNCTION upstream_issue_1475_cache;
