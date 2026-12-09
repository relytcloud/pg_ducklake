-- Upstream: test/sql/comments/comment_drop_column.test
-- Dropping a column closes its active column tags.
CREATE TABLE upstream_comment_drop (a integer, b integer) USING ducklake;
COMMENT ON COLUMN upstream_comment_drop.b IS 'drop me';
ALTER TABLE upstream_comment_drop DROP COLUMN b;
SELECT count(*) FROM ducklake.ducklake_column_tag WHERE end_snapshot IS NULL AND value = 'drop me';

-- Add, comment on, and drop a column in one transaction.
CREATE TABLE upstream_comment_drop_same_txn (a integer) USING ducklake;
BEGIN;
ALTER TABLE upstream_comment_drop_same_txn ADD COLUMN b integer;
COMMENT ON COLUMN upstream_comment_drop_same_txn.b IS 'never committed';
ALTER TABLE upstream_comment_drop_same_txn DROP COLUMN b;
COMMIT;
SELECT count(*) FROM ducklake.ducklake_column_tag WHERE end_snapshot IS NULL AND value = 'never committed';

-- Comment on an existing column and drop it in one transaction.
CREATE TABLE upstream_comment_then_drop (a integer, b integer) USING ducklake;
BEGIN;
COMMENT ON COLUMN upstream_comment_then_drop.b IS 'gone';
ALTER TABLE upstream_comment_then_drop DROP COLUMN b;
COMMIT;
SELECT count(*) FROM ducklake.ducklake_column_tag WHERE end_snapshot IS NULL AND value = 'gone';

-- A committed comment survives a rename.
CREATE TABLE upstream_comment_renamed (a integer, c integer) USING ducklake;
COMMENT ON COLUMN upstream_comment_renamed.c IS 'keep me';
ALTER TABLE upstream_comment_renamed RENAME COLUMN c TO d;
SELECT count(*) FROM ducklake.ducklake_column_tag WHERE end_snapshot IS NULL AND value = 'keep me';
SELECT col_description('upstream_comment_renamed'::regclass, 2);

-- A comment set and renamed in one transaction survives as well.
CREATE TABLE upstream_comment_then_rename (a integer, c integer) USING ducklake;
BEGIN;
COMMENT ON COLUMN upstream_comment_then_rename.c IS 'survives rename';
ALTER TABLE upstream_comment_then_rename RENAME COLUMN c TO d;
COMMIT;
SELECT count(*) FROM ducklake.ducklake_column_tag WHERE end_snapshot IS NULL AND value = 'survives rename';
SELECT col_description('upstream_comment_then_rename'::regclass, 2);

DROP TABLE upstream_comment_drop, upstream_comment_drop_same_txn, upstream_comment_then_drop,
    upstream_comment_renamed, upstream_comment_then_rename;
SELECT count(*) FROM ducklake.ducklake_column_tag
WHERE end_snapshot IS NULL AND value IN ('drop me', 'never committed', 'gone', 'keep me', 'survives rename');
