-- Upstream: test/sql/issues/issue_1001_nested_not_null.test
-- NOT NULL is enforced on LIST and VARIANT columns (STRUCT and MAP column types have no PostgreSQL spelling).
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_issue_1001 (id integer, l integer[] NOT NULL, t text[] NOT NULL) USING ducklake;
INSERT INTO upstream_issue_1001 VALUES (1, NULL, ARRAY['a']);
INSERT INTO upstream_issue_1001 VALUES (2, ARRAY[1], NULL);
-- NULL values inside the column are allowed.
INSERT INTO upstream_issue_1001 VALUES (4, ARRAY[NULL::integer], ARRAY[NULL::text]);
-- Rows written to files are checked too.
INSERT INTO upstream_issue_1001
SELECT 5, CASE WHEN g = 500 THEN NULL ELSE ARRAY[1] END, ARRAY['a'] FROM generate_series(0, 999) AS g;
INSERT INTO upstream_issue_1001 SELECT 6, ARRAY[1], ARRAY['a'] FROM generate_series(0, 999) AS g;
UPDATE upstream_issue_1001 SET l = NULL WHERE id = 4;
UPDATE upstream_issue_1001 SET t = NULL WHERE id = 6;
MERGE INTO upstream_issue_1001 tgt USING (SELECT 7 AS id) src ON tgt.id = src.id
WHEN NOT MATCHED THEN INSERT VALUES (7, NULL, ARRAY['a']);
SELECT id, count(*) FROM upstream_issue_1001 GROUP BY id ORDER BY id;

CREATE TABLE upstream_issue_1001_variant (id integer, v ducklake.variant NOT NULL) USING ducklake;
INSERT INTO upstream_issue_1001_variant VALUES (1, NULL);
INSERT INTO upstream_issue_1001_variant VALUES (2, '42');
SELECT count(*) FROM upstream_issue_1001_variant;

-- Dropping the constraint allows NULL values again.
ALTER TABLE upstream_issue_1001 ALTER l DROP NOT NULL;
INSERT INTO upstream_issue_1001 VALUES (8, NULL, ARRAY['a']);
SELECT count(*) FROM upstream_issue_1001 WHERE l IS NULL;
DROP TABLE upstream_issue_1001;
DROP TABLE upstream_issue_1001_variant;
CALL ducklake.set_option('data_inlining_row_limit', 0);
