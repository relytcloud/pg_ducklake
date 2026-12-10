-- Upstream: test/sql/metadata/default_order.test
SELECT ducklake.raw_query($$ SET default_order = 'DESC' $$);
CREATE TABLE upstream_default_order_t (a integer, s text) USING ducklake;
INSERT INTO upstream_default_order_t VALUES (1, 'x');
ALTER TABLE upstream_default_order_t ADD COLUMN c integer;
SELECT * FROM ducklake.query($$ SELECT column_name FROM (DESCRIBE pgducklake.public.upstream_default_order_t) $$);
INSERT INTO upstream_default_order_t VALUES (2, 'y', 20);
ALTER TABLE upstream_default_order_t RENAME COLUMN s TO str;
INSERT INTO upstream_default_order_t VALUES (3, 'z', 30);
SELECT count(*), sum(a), sum(c), min(str), max(str) FROM upstream_default_order_t;
CREATE TABLE upstream_default_order_p (ts timestamp, id integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_default_order_p'::regclass);
CALL ducklake.set_partition('upstream_default_order_p'::regclass, 'year(ts)', 'bucket(4, id)');
INSERT INTO upstream_default_order_p (ts, id) VALUES ('2020-05-01', 1), ('2021-05-01', 2), ('2022-05-01', 3), ('2023-05-01', 4);
SELECT ducklake.raw_query($$ RESET default_order $$);
CALL ducklake.recycle_ddb();
SELECT a, str, c FROM upstream_default_order_t ORDER BY a;
SELECT count(*) FROM upstream_default_order_p WHERE id = 3;
SELECT count(*) FROM upstream_default_order_p WHERE id IN (1, 4);
-- the first partition key is the year
SELECT pv.partition_value FROM ducklake.ducklake_file_partition_value pv
JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_default_order_p' AND pv.partition_key_index = 0 ORDER BY pv.partition_value;
SELECT * FROM ducklake.get_partition('upstream_default_order_p'::regclass);
DROP TABLE upstream_default_order_t, upstream_default_order_p;
