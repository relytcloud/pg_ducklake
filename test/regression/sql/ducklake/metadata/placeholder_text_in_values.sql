-- Upstream: test/sql/metadata/placeholder_text_in_values.test
-- Values, names and commit info that contain metadata placeholder text are stored as they are.
-- PostgreSQL has no STRUCT column type, so the nested column is a list.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_placeholder_t (s text, l text[]) USING ducklake;
INSERT INTO upstream_placeholder_t
SELECT * FROM (VALUES ('{SNAPSHOT_ID}', ARRAY['{NEXT_FILE_ID}', '{SCHEMA_VERSION}']), ('{METADATA_CATALOG}', NULL)) AS v(s, l);
SELECT s, l FROM upstream_placeholder_t ORDER BY s;

CREATE TABLE upstream_placeholder_f (s text) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_placeholder_f'::regclass);
INSERT INTO upstream_placeholder_f VALUES ('{SNAPSHOT_ID}');
SELECT count(*) FROM upstream_placeholder_f WHERE s = '{SNAPSHOT_ID}';
INSERT INTO upstream_placeholder_f VALUES ('{METADATA_CATALOG}'), ('{DATA_PATH}');
SELECT s FROM upstream_placeholder_f WHERE s IN ('{METADATA_CATALOG}', '{DATA_PATH}') ORDER BY s;

-- A commit message with quotes is not run as SQL inside an inlined value.
BEGIN;
INSERT INTO upstream_placeholder_t (s) VALUES ('{COMMIT_MESSAGE}');
CALL ducklake.set_commit_message('author {SNAPSHOT_ID}', '|| upper(chr(104) || chr(105)) || {METADATA_CATALOG}');
COMMIT;
SELECT count(*) FROM upstream_placeholder_t WHERE s = '{COMMIT_MESSAGE}';

CREATE TABLE "upstream_tbl_{SNAPSHOT_ID}" ("col_{NEXT_CATALOG_ID}" text DEFAULT '{SNAPSHOT_ID}', i integer) USING ducklake;
COMMENT ON TABLE "upstream_tbl_{SNAPSHOT_ID}" IS 'comment {SNAPSHOT_ID}';
CREATE VIEW upstream_placeholder_v AS SELECT '{SNAPSHOT_ID}' AS s;
INSERT INTO "upstream_tbl_{SNAPSHOT_ID}" (i) VALUES (1);
CALL ducklake.recycle_ddb();

SELECT s, l FROM upstream_placeholder_t ORDER BY s;
SELECT * FROM "upstream_tbl_{SNAPSHOT_ID}";
SELECT c.column_name FROM ducklake.ducklake_column c
JOIN ducklake.ducklake_table t ON t.table_id = c.table_id AND t.end_snapshot IS NULL
WHERE t.table_name = 'upstream_tbl_{SNAPSHOT_ID}' AND c.end_snapshot IS NULL ORDER BY 1;
SELECT * FROM ducklake.query($$
    SELECT comment FROM duckdb_tables()
    WHERE database_name = 'pgducklake' AND table_name = 'upstream_tbl_{SNAPSHOT_ID}' $$);
SELECT * FROM upstream_placeholder_v;
SELECT DISTINCT r['author']::text AS author, r['commit_message']::text AS commit_message
FROM ducklake.snapshots() AS r WHERE r['author']::text = 'author {SNAPSHOT_ID}';

DROP VIEW upstream_placeholder_v;
DROP TABLE upstream_placeholder_t, upstream_placeholder_f, "upstream_tbl_{SNAPSHOT_ID}";
DELETE FROM ducklake.ducklake_metadata WHERE key = 'data_inlining_row_limit' AND scope = 'table';
CALL ducklake.set_option('data_inlining_row_limit', 0);
