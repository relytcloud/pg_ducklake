-- Upstream: test/sql/data_inlining/data_inlining_flush_transaction_delete.test
CALL ducklake.set_option('data_inlining_row_limit', 10);

-- only the current version of a row updated in the transaction is skipped
CREATE TABLE upstream_ftd_u (id integer, k integer) USING ducklake;
INSERT INTO upstream_ftd_u VALUES (1, 1), (2, 2), (3, 3);
SELECT max(snapshot_id) AS v2 FROM ducklake.ducklake_snapshot \gset
UPDATE upstream_ftd_u SET k = 20 WHERE id = 1;
SELECT max(snapshot_id) AS v3 FROM ducklake.ducklake_snapshot \gset
DELETE FROM upstream_ftd_u WHERE id = 3;
SELECT max(snapshot_id) AS v4 FROM ducklake.ducklake_snapshot \gset
BEGIN;
UPDATE upstream_ftd_u SET k = 30 WHERE id = 1;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_ftd_u'::regclass) AS r;
COMMIT;
SELECT id, k FROM upstream_ftd_u ORDER BY id;
SELECT r['id']::integer AS id, r['k']::integer AS k
FROM ducklake.time_travel('upstream_ftd_u'::regclass, :v2) AS r ORDER BY 1;
-- the version that the transaction updated keeps its history
SELECT r['id']::integer AS id, r['k']::integer AS k
FROM ducklake.time_travel('upstream_ftd_u'::regclass, :v4) AS r ORDER BY 1;
SELECT count(*) AS flushed_tables FROM ducklake.flush_inlined_data('upstream_ftd_u'::regclass);
SELECT r['id']::integer AS id, r['k']::integer AS k
FROM ducklake.time_travel('upstream_ftd_u'::regclass, :v3) AS r ORDER BY 1;
SELECT id, k FROM upstream_ftd_u ORDER BY id;

-- rows deleted in the transaction do not shift the positions of committed deletes
CREATE TABLE upstream_ftd_s (id integer, k integer) USING ducklake;
INSERT INTO upstream_ftd_s VALUES (1, 30), (2, 20), (3, 10);
CALL ducklake.set_sort('upstream_ftd_s'::regclass, 'k');
DELETE FROM upstream_ftd_s WHERE id = 1;
BEGIN;
DELETE FROM upstream_ftd_s WHERE id = 2;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_ftd_s'::regclass) AS r;
COMMIT;
SELECT id FROM upstream_ftd_s ORDER BY id;

DROP TABLE upstream_ftd_u, upstream_ftd_s;
CALL ducklake.set_option('data_inlining_row_limit', 0);
