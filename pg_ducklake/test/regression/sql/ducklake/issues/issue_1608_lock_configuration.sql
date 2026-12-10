-- Upstream: test/sql/issues/issue_1608_lock_configuration.test
-- A DuckLake keeps working after SET lock_configuration.
CREATE TABLE upstream_issue_1608 USING ducklake AS SELECT g AS i FROM generate_series(0, 9) AS g;
SELECT ducklake.raw_query($$ SET lock_configuration = true $$);
SELECT count(*) FROM upstream_issue_1608;
INSERT INTO upstream_issue_1608 VALUES (10);
UPDATE upstream_issue_1608 SET i = i + 100 WHERE i = 0;
DELETE FROM upstream_issue_1608 WHERE i = 1;
BEGIN;
INSERT INTO upstream_issue_1608 VALUES (11);
COMMIT;
SELECT count(*), max(i) FROM upstream_issue_1608;
SELECT ducklake.raw_query($$ CHECKPOINT pgducklake $$);
SELECT count(*) FROM upstream_issue_1608;
-- The metadata connection leaves the settings of the session alone.
SELECT * FROM ducklake.query($$ SELECT current_setting('current_transaction_invalidation_policy') AS policy $$);
SELECT ducklake.raw_query($$ SET threads = 2 $$);
-- A fresh DuckDB instance drops the lock.
CALL ducklake.recycle_ddb();
SELECT count(*) FROM upstream_issue_1608;
DROP TABLE upstream_issue_1608;
