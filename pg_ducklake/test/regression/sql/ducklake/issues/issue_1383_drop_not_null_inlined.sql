-- Upstream: test/sql/issues/issue_1383_drop_not_null_inlined.test
-- Inlined rows written after ALTER COLUMN DROP NOT NULL can be flushed.
CALL ducklake.set_option('data_inlining_row_limit', 100);
CREATE TABLE upstream_issue_1383_t (a text NOT NULL, v double precision) USING ducklake;
INSERT INTO upstream_issue_1383_t VALUES ('x', 1);
ALTER TABLE upstream_issue_1383_t ALTER COLUMN a DROP NOT NULL;
INSERT INTO upstream_issue_1383_t (v) VALUES (2);
-- The rows that may be NULL go into an inlined table of the new schema version.
SELECT count(*) FROM ducklake.ducklake_inlined_data_tables i JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_issue_1383_t';
SELECT r['rows_flushed']::bigint AS rows_flushed
FROM ducklake.flush_inlined_data('upstream_issue_1383_t'::regclass) AS r;
SELECT count(*), count(a) FROM upstream_issue_1383_t;
SELECT a, v FROM upstream_issue_1383_t ORDER BY v;

-- A checkpoint flushes the same rows.
CREATE TABLE upstream_issue_1383_c (a text NOT NULL, v double precision) USING ducklake;
INSERT INTO upstream_issue_1383_c VALUES ('x', 1);
ALTER TABLE upstream_issue_1383_c ALTER COLUMN a DROP NOT NULL;
INSERT INTO upstream_issue_1383_c (v) VALUES (2);
SELECT ducklake.raw_query($$ CHECKPOINT pgducklake $$);
SELECT count(*), count(a) FROM upstream_issue_1383_c;
SELECT count(*) > 0 AS flushed_to_files FROM ducklake.list_files('upstream_issue_1383_c'::regclass);

-- Setting the constraint again keeps the rows readable.
CREATE TABLE upstream_issue_1383_s (a text, v double precision) USING ducklake;
INSERT INTO upstream_issue_1383_s VALUES ('x', 1);
ALTER TABLE upstream_issue_1383_s ALTER COLUMN a SET NOT NULL;
INSERT INTO upstream_issue_1383_s VALUES ('y', 2);
SELECT r['rows_flushed']::bigint AS rows_flushed
FROM ducklake.flush_inlined_data('upstream_issue_1383_s'::regclass) AS r;
SELECT count(*), count(a) FROM upstream_issue_1383_s;

-- A later change to the same column in the same transaction does not cancel the new inlined table.
CREATE TABLE upstream_issue_1383_d (a text NOT NULL, v double precision) USING ducklake;
INSERT INTO upstream_issue_1383_d VALUES ('x', 1);
BEGIN;
ALTER TABLE upstream_issue_1383_d ALTER COLUMN a DROP NOT NULL;
ALTER TABLE upstream_issue_1383_d ALTER COLUMN a SET DEFAULT 'd';
INSERT INTO upstream_issue_1383_d VALUES (NULL, 2);
COMMIT;
INSERT INTO upstream_issue_1383_d (v) VALUES (3);
SELECT r['rows_flushed']::bigint AS rows_flushed
FROM ducklake.flush_inlined_data('upstream_issue_1383_d'::regclass) AS r;
SELECT a, v FROM upstream_issue_1383_d ORDER BY v;
DROP TABLE upstream_issue_1383_t;
DROP TABLE upstream_issue_1383_c;
DROP TABLE upstream_issue_1383_s;
DROP TABLE upstream_issue_1383_d;
CALL ducklake.set_option('data_inlining_row_limit', 0);
