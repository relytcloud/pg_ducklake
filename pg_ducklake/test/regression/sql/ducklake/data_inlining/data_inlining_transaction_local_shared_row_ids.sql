-- Upstream: test/sql/data_inlining/data_inlining_transaction_local_shared_row_ids.test
CALL ducklake.set_option('data_inlining_row_limit', 10);

-- update a row of a transaction local file while inlined rows exist
CREATE TABLE upstream_shared_rid_1 (id integer, v integer) USING ducklake;
BEGIN;
INSERT INTO upstream_shared_rid_1 SELECT i, 0 FROM generate_series(0, 19) AS g(i);
INSERT INTO upstream_shared_rid_1 VALUES (100, 0);
UPDATE upstream_shared_rid_1 SET v = 1 WHERE id = 0;
SELECT count(*) AS inlined_rows FROM upstream_shared_rid_1 WHERE id = 100;
DELETE FROM upstream_shared_rid_1 WHERE id = 100;
SELECT count(*), sum(v) FROM upstream_shared_rid_1;
COMMIT;
SELECT count(*), sum(v) FROM upstream_shared_rid_1;

-- update rows of two transaction local partition files
CREATE TABLE upstream_shared_rid_2 (id integer, p integer, v integer) USING ducklake;
CALL ducklake.set_partition('upstream_shared_rid_2'::regclass, 'p');
CALL ducklake.set_option('data_inlining_row_limit', 1, 'upstream_shared_rid_2'::regclass);
SELECT table_id AS rid2_table_id FROM ducklake.ducklake_table
WHERE table_name = 'upstream_shared_rid_2' AND end_snapshot IS NULL \gset
BEGIN;
INSERT INTO upstream_shared_rid_2 VALUES (1, 1, 0), (2, 2, 0);
UPDATE upstream_shared_rid_2 SET v = 1 WHERE id = 1;
UPDATE upstream_shared_rid_2 SET v = 1 WHERE id = 2;
DELETE FROM upstream_shared_rid_2 WHERE id = 1;
COMMIT;
SELECT id, v FROM upstream_shared_rid_2 ORDER BY id;

-- merge into transaction local inlined data
CREATE TABLE upstream_shared_rid_3 (id integer, v integer) USING ducklake;
BEGIN;
INSERT INTO upstream_shared_rid_3 VALUES (1, 100);
MERGE INTO upstream_shared_rid_3 AS t USING (VALUES (1), (2), (3)) AS s(id) ON t.id = s.id
    WHEN MATCHED THEN UPDATE SET v = 101
    WHEN NOT MATCHED THEN INSERT VALUES (s.id, 0);
SELECT id, v FROM upstream_shared_rid_3 ORDER BY id;
DELETE FROM upstream_shared_rid_3 WHERE id = 1;
COMMIT;
SELECT id, v FROM upstream_shared_rid_3 ORDER BY id;

DROP TABLE upstream_shared_rid_3;
CREATE TABLE upstream_shared_rid_3 (id integer, v integer) USING ducklake;
BEGIN;
INSERT INTO upstream_shared_rid_3 VALUES (1, 100);
MERGE INTO upstream_shared_rid_3 AS t USING (VALUES (1), (2), (3)) AS s(id) ON t.id = s.id
    WHEN MATCHED THEN UPDATE SET v = 101
    WHEN NOT MATCHED THEN INSERT VALUES (s.id, 0);
UPDATE upstream_shared_rid_3 SET v = 7 WHERE id = 1;
COMMIT;
SELECT id, v FROM upstream_shared_rid_3 ORDER BY id;

DROP TABLE upstream_shared_rid_1, upstream_shared_rid_2, upstream_shared_rid_3;
DELETE FROM ducklake.ducklake_metadata
WHERE key = 'data_inlining_row_limit' AND scope = 'table' AND scope_id = :rid2_table_id;
CALL ducklake.set_option('data_inlining_row_limit', 0);
