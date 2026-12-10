-- Upstream: test/sql/default/nested_column_default.test
CREATE TABLE upstream_nested_default (l integer[] DEFAULT ARRAY[1, 2]) USING ducklake;
CREATE TABLE upstream_nested_default (l integer[] DEFAULT '{1,2}') USING ducklake;
CREATE TABLE upstream_nested_default (l integer[]) USING ducklake;
ALTER TABLE upstream_nested_default ALTER l SET DEFAULT ARRAY[1, 2];
SELECT count(*) FROM upstream_nested_default;
DROP TABLE upstream_nested_default;
