-- Upstream: test/sql/update/update_rows_inserted_in_transaction.test
-- Rows updated in the transaction that inserted them get fresh row ids at commit.
CALL ducklake.set_option('data_inlining_row_limit', 0);
-- two transactions each insert and update a row
CREATE TABLE upstream_uriit_t (id bigint, v integer) USING ducklake;
BEGIN;
INSERT INTO upstream_uriit_t VALUES (1, 10), (2, 20);
UPDATE upstream_uriit_t SET v = v + 1 WHERE id = 1;
COMMIT;
BEGIN;
INSERT INTO upstream_uriit_t VALUES (3, 30), (4, 40);
UPDATE upstream_uriit_t SET v = v + 1 WHERE id = 3;
COMMIT;
SELECT count(*), count(DISTINCT ducklake.rowid()), max(ducklake.rowid()) < 1000000000000000000 AS committed_row_ids FROM upstream_uriit_t;
SELECT max(snapshot_id) AS before_update FROM ducklake.ducklake_snapshot \gset
UPDATE upstream_uriit_t SET v = 0 WHERE id IN (1, 3);
SELECT r['change_type'] AS change_type, count(*)
FROM ducklake.table_changes('upstream_uriit_t'::regclass, :before_update::bigint + 1, :before_update::bigint + 1) AS r
GROUP BY 1 ORDER BY 1;
DELETE FROM upstream_uriit_t WHERE ducklake.rowid() = (SELECT ducklake.rowid() FROM upstream_uriit_t WHERE id = 3);
SELECT id, v FROM upstream_uriit_t ORDER BY id;
-- one update of committed rows and rows inserted in the same transaction, twice
CREATE TABLE upstream_uriit_mixed (id bigint, v integer) USING ducklake;
INSERT INTO upstream_uriit_mixed SELECT i, 0 FROM generate_series(0, 4) AS g(i);
SELECT string_agg(ducklake.rowid()::text, ',' ORDER BY id) AS committed_row_ids FROM upstream_uriit_mixed \gset
BEGIN;
INSERT INTO upstream_uriit_mixed SELECT i, 0 FROM generate_series(5, 9) AS g(i);
UPDATE upstream_uriit_mixed SET v = v + 1;
UPDATE upstream_uriit_mixed SET v = v + 1 WHERE id % 2 = 0;
COMMIT;
SELECT count(*), count(DISTINCT ducklake.rowid()), max(ducklake.rowid()) < 1000000000000000000 AS committed_row_ids, sum(v) FROM upstream_uriit_mixed;
SELECT string_agg(ducklake.rowid()::text, ',' ORDER BY id) = :'committed_row_ids' AS row_ids_kept FROM upstream_uriit_mixed WHERE id < 5;
-- a partitioned table
CREATE TABLE upstream_uriit_part (p integer, id bigint, v integer) USING ducklake;
CALL ducklake.set_partition('upstream_uriit_part'::regclass, 'p');
INSERT INTO upstream_uriit_part SELECT i % 2, i, 0 FROM generate_series(0, 3) AS g(i);
BEGIN;
INSERT INTO upstream_uriit_part SELECT i % 2, i, 0 FROM generate_series(4, 7) AS g(i);
UPDATE upstream_uriit_part SET v = 1 WHERE id % 4 = 0;
COMMIT;
SELECT count(*), count(DISTINCT ducklake.rowid()), max(ducklake.rowid()) < 1000000000000000000 AS committed_row_ids, sum(v) FROM upstream_uriit_part;
-- a MERGE update of rows inserted in the same transaction
CREATE TABLE upstream_uriit_m (id bigint, v integer) USING ducklake;
BEGIN;
INSERT INTO upstream_uriit_m VALUES (1, 10), (2, 20);
MERGE INTO upstream_uriit_m AS m USING (VALUES (1), (3)) AS s(id) ON m.id = s.id
    WHEN MATCHED THEN UPDATE SET v = v + 1
    WHEN NOT MATCHED THEN INSERT VALUES (s.id, 0);
COMMIT;
SELECT id, v FROM upstream_uriit_m ORDER BY id;
DROP TABLE upstream_uriit_t, upstream_uriit_mixed, upstream_uriit_part, upstream_uriit_m;
