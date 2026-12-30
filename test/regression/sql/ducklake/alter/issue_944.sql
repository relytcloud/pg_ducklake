-- Upstream: test/sql/alter/issue_944.test
CALL ducklake.set_option('data_inlining_row_limit', 100);
CREATE TABLE upstream_issue_944 (_ducklake_row_id integer) USING ducklake;
CREATE TABLE upstream_issue_944 (a integer) USING ducklake;
ALTER TABLE upstream_issue_944 ADD COLUMN _ducklake_col integer;
ALTER TABLE upstream_issue_944 RENAME COLUMN a TO _ducklake_col;
SELECT * FROM upstream_issue_944;
-- the names from the original issue are regular columns
CREATE TABLE upstream_issue_944_2 (row_id integer) USING ducklake;
ALTER TABLE upstream_issue_944_2 ADD COLUMN begin_snapshot integer;
ALTER TABLE upstream_issue_944_2 RENAME COLUMN begin_snapshot TO end_snapshot;
SELECT * FROM upstream_issue_944_2;
DROP TABLE upstream_issue_944, upstream_issue_944_2;
CALL ducklake.set_option('data_inlining_row_limit', 0);
