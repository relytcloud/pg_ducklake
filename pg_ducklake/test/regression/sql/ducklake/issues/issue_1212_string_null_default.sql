-- Upstream: test/sql/issues/issue_1212_string_null_default.test
-- A column default of the string NULL is not loaded as a missing default.
CREATE TABLE upstream_issue_1212 (id integer, s text DEFAULT 'NULL', b bytea DEFAULT 'NULL'::bytea, x text)
USING ducklake;
ALTER TABLE upstream_issue_1212 ALTER x SET DEFAULT 'NULL';
INSERT INTO upstream_issue_1212 (id) VALUES (1);
CALL ducklake.recycle_ddb();
INSERT INTO upstream_issue_1212 (id) VALUES (2);
SELECT id, s = 'NULL' AS s_is_string, b = 'NULL'::bytea AS b_is_string, x = 'NULL' AS x_is_string
FROM upstream_issue_1212 ORDER BY id;
DROP TABLE upstream_issue_1212;
