-- Upstream: test/sql/data_inlining/inlined_negative_interval.test
-- The STRUCT(iv INTERVAL)[] case is omitted: STRUCT columns have no PostgreSQL DDL spelling.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_neg_interval_t (i integer, iv interval) USING ducklake;
CREATE TABLE upstream_neg_interval_u (j integer) USING ducklake;
INSERT INTO upstream_neg_interval_t VALUES (1, INTERVAL '-3 days');
INSERT INTO upstream_neg_interval_t SELECT 1, INTERVAL '-3 days';
INSERT INTO upstream_neg_interval_t VALUES (2, INTERVAL '3 days');
UPDATE upstream_neg_interval_t SET iv = -iv;
INSERT INTO upstream_neg_interval_u VALUES (10);
SELECT count(*) AS flushed_tables FROM ducklake.flush_inlined_data() AS r
WHERE r['table_name']::text LIKE 'upstream_neg_interval_%';
SELECT (SELECT count(*) FROM ducklake.list_files('upstream_neg_interval_u'::regclass)) AS u_files,
       (SELECT count(*) FROM ducklake.list_files('upstream_neg_interval_t'::regclass)) AS t_files;
SELECT * FROM upstream_neg_interval_t;
DROP TABLE upstream_neg_interval_t, upstream_neg_interval_u;
CALL ducklake.set_option('data_inlining_row_limit', 0);
