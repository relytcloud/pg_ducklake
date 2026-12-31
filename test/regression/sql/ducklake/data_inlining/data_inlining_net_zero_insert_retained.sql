-- Upstream: test/sql/data_inlining/data_inlining_net_zero_insert_retained.test
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_net_zero_retained USING ducklake AS SELECT 1 AS id;
BEGIN;
INSERT INTO upstream_net_zero_retained VALUES (2);
DELETE FROM upstream_net_zero_retained WHERE id = 1;
DELETE FROM upstream_net_zero_retained WHERE id = 2;
COMMIT;
SELECT count(*) FROM upstream_net_zero_retained;
SELECT * FROM ducklake.query($$
  SELECT changes['inlined_insert'] IS NULL AS no_inlined_insert, len(changes['inlined_delete']) AS inlined_delete_tables
  FROM ducklake_snapshots('pgducklake') ORDER BY snapshot_id DESC LIMIT 1
$$);
DROP TABLE upstream_net_zero_retained;
CALL ducklake.set_option('data_inlining_row_limit', 0);
