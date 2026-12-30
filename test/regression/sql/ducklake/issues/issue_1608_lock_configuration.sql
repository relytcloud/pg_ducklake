-- Upstream: test/sql/issues/issue_1608_lock_configuration.test
-- Adapted: lock_configuration is engine-wide, so the lock is set for the database and the worker is restarted.
-- A DuckLake keeps working under lock_configuration.
CREATE PROCEDURE upstream_issue_1608_restart_worker() LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_terminate_backend(worker_pid) FROM ducklake.worker_stats();
  WHILE EXISTS (SELECT 1 FROM ducklake.worker_stats() WHERE worker_pid IS NOT NULL) LOOP
    PERFORM pg_sleep(0.01);
  END LOOP;
END $$;
CREATE TABLE upstream_issue_1608 USING ducklake AS SELECT g AS i FROM generate_series(0, 9) AS g;
ALTER DATABASE :"DBNAME" SET ducklake.worker_duckdb_settings = 'lock_configuration = true';
CALL upstream_issue_1608_restart_worker();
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
SELECT ducklake.raw_query($$ SET preserve_insertion_order = false $$);
-- A worker started without the setting is not locked.
ALTER DATABASE :"DBNAME" RESET ducklake.worker_duckdb_settings;
CALL upstream_issue_1608_restart_worker();
SELECT * FROM ducklake.query($$ SELECT current_setting('lock_configuration') AS locked $$);
SELECT count(*) FROM upstream_issue_1608;
DROP PROCEDURE upstream_issue_1608_restart_worker;
DROP TABLE upstream_issue_1608;
