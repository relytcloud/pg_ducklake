-- Upstream: test/sql/comments/comment_on_column_invalid.test
-- COMMENT ON COLUMN fails for a column the table does not have.
CREATE TABLE upstream_comment_invalid (i integer) USING ducklake;
COMMENT ON COLUMN upstream_comment_invalid.nope IS 'x';
-- The database stays usable and the comment of an existing column still works.
COMMENT ON COLUMN upstream_comment_invalid.I IS 'ok';
SELECT col_description('upstream_comment_invalid'::regclass, 1);
SELECT ct.value
FROM ducklake.ducklake_column_tag ct JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_comment_invalid' AND ct.end_snapshot IS NULL;
-- Inside a transaction the error only aborts the transaction.
BEGIN;
INSERT INTO upstream_comment_invalid VALUES (1);
COMMENT ON COLUMN upstream_comment_invalid.nope IS 'x';
ROLLBACK;
SELECT count(*) FROM upstream_comment_invalid;
DROP TABLE upstream_comment_invalid;
