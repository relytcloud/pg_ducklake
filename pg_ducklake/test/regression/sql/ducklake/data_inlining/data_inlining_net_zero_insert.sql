-- Upstream: test/sql/data_inlining/data_inlining_net_zero_insert.test
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_net_zero USING ducklake AS SELECT 1 AS id;
SELECT max(snapshot_id) AS v1 FROM ducklake.ducklake_snapshot \gset
BEGIN;
INSERT INTO upstream_net_zero VALUES (2);
DELETE FROM upstream_net_zero WHERE id = 2;
COMMIT;
SELECT max(snapshot_id) = :v1 AS no_new_snapshot FROM ducklake.ducklake_snapshot;
BEGIN;
INSERT INTO upstream_net_zero VALUES (2), (3);
DELETE FROM upstream_net_zero WHERE id = 2;
UPDATE upstream_net_zero SET id = 4 WHERE id = 3;
DELETE FROM upstream_net_zero WHERE id = 4;
COMMIT;
SELECT max(snapshot_id) = :v1 AS no_new_snapshot FROM ducklake.ducklake_snapshot;
SELECT * FROM upstream_net_zero ORDER BY id;

-- Deleting committed data must still create a snapshot.
BEGIN;
INSERT INTO upstream_net_zero VALUES (2);
DELETE FROM upstream_net_zero;
COMMIT;
SELECT max(snapshot_id) = :v1 + 1 AS one_new_snapshot FROM ducklake.ducklake_snapshot;
SELECT count(*) FROM upstream_net_zero;

-- A new insert after removing the collection must survive.
BEGIN;
INSERT INTO upstream_net_zero VALUES (3);
DELETE FROM upstream_net_zero;
INSERT INTO upstream_net_zero VALUES (4);
COMMIT;
SELECT * FROM upstream_net_zero ORDER BY id;
DROP TABLE upstream_net_zero;
CALL ducklake.set_option('data_inlining_row_limit', 0);
