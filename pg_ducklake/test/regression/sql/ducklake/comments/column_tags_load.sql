-- Upstream: test/sql/comments/column_tags_load.test
-- A catalog with column tags other than comments loads, and keeps those tags.
CREATE TABLE upstream_column_tags_load (id integer, v text) USING ducklake;
CREATE TABLE upstream_column_tags_other (i integer) USING ducklake;
INSERT INTO upstream_column_tags_other VALUES (1), (2);
COMMENT ON COLUMN upstream_column_tags_load.v IS 'a comment';
INSERT INTO ducklake.ducklake_column_tag
SELECT c.table_id, c.column_id, c.begin_snapshot, NULL, 'owner', 'maintenance'
FROM ducklake.ducklake_column c JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_column_tags_load' AND c.column_name = 'id' AND c.end_snapshot IS NULL;
CALL ducklake.recycle_ddb();
SELECT count(*) FROM upstream_column_tags_other;
SELECT * FROM ducklake.query($$
    SELECT column_name, comment, tags FROM duckdb_columns()
    WHERE database_name = 'pgducklake' AND table_name = 'upstream_column_tags_load'
    ORDER BY column_index
$$);
COMMENT ON COLUMN upstream_column_tags_load.id IS 'the id';
SELECT * FROM ducklake.query($$
    SELECT comment, tags FROM duckdb_columns()
    WHERE database_name = 'pgducklake' AND table_name = 'upstream_column_tags_load' AND column_name = 'id'
$$);
SELECT ct.key, ct.value
FROM ducklake.ducklake_column_tag ct JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_column_tags_load' AND ct.end_snapshot IS NULL
ORDER BY ct.column_id, ct.key;
DROP TABLE upstream_column_tags_load;
DROP TABLE upstream_column_tags_other;
DELETE FROM ducklake.ducklake_column_tag WHERE key = 'owner' AND value = 'maintenance';
