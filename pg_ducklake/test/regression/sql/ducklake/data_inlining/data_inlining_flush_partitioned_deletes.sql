-- Upstream: test/sql/data_inlining/data_inlining_flush_partitioned_deletes.test
CALL ducklake.set_option('data_inlining_row_limit', 1000);

-- a transform partition with a sort order set after the update
CREATE TABLE upstream_fpd_t (id bigint, dt date, ts timestamp, b boolean) USING ducklake;
CALL ducklake.set_partition('upstream_fpd_t'::regclass, 'month(dt)');
INSERT INTO upstream_fpd_t
SELECT i, (TIMESTAMP '2028-04-04' + (i - 2903) * 3 * INTERVAL '1 day')::date, TIMESTAMP '2009-11-04', i % 3 = 0
FROM generate_series(2903, 2932) AS g(i);
UPDATE upstream_fpd_t SET ts = TIMESTAMP '2010-02-26' WHERE id % 7 = 0 OR id % 11 = 0;
SELECT max(snapshot_id) AS vupdate FROM ducklake.ducklake_snapshot \gset
CALL ducklake.set_sort('upstream_fpd_t'::regclass, 'b DESC');
INSERT INTO upstream_fpd_t
SELECT i, DATE '2011-09-01', TIMESTAMP '2009-12-25', i % 2 = 0 FROM generate_series(30, 59) AS g(i);
CREATE TEMP TABLE upstream_fpd_t_before AS SELECT * FROM upstream_fpd_t;
CREATE TEMP TABLE upstream_fpd_t_update AS
SELECT r['id']::bigint AS id, r['dt']::date AS dt, r['ts']::timestamp AS ts, r['b']::boolean AS b
FROM ducklake.time_travel('upstream_fpd_t'::regclass, :vupdate) AS r;
SELECT count(*) FROM upstream_fpd_t_before;
SELECT count(*) FROM upstream_fpd_t_update;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_fpd_t'::regclass) AS r;
SELECT (SELECT count(*) FROM (SELECT * FROM upstream_fpd_t_before EXCEPT ALL SELECT * FROM upstream_fpd_t) x) AS missing,
       (SELECT count(*) FROM (SELECT * FROM upstream_fpd_t EXCEPT ALL SELECT * FROM upstream_fpd_t_before) x) AS extra;
SELECT id, ts FROM upstream_fpd_t WHERE id IN (2912, 2915, 2917, 2921) ORDER BY id;
CREATE TEMP TABLE upstream_fpd_t_update_after AS
SELECT r['id']::bigint AS id, r['dt']::date AS dt, r['ts']::timestamp AS ts, r['b']::boolean AS b
FROM ducklake.time_travel('upstream_fpd_t'::regclass, :vupdate) AS r;
SELECT (SELECT count(*) FROM (SELECT * FROM upstream_fpd_t_update EXCEPT ALL SELECT * FROM upstream_fpd_t_update_after) x) AS missing,
       (SELECT count(*) FROM (SELECT * FROM upstream_fpd_t_update_after EXCEPT ALL SELECT * FROM upstream_fpd_t_update) x) AS extra;

-- an identity partition without a sort order
CREATE TABLE upstream_fpd_u (id bigint, dt date, v text) USING ducklake;
CALL ducklake.set_partition('upstream_fpd_u'::regclass, 'dt');
INSERT INTO upstream_fpd_u
SELECT i, (TIMESTAMP '2028-01-01' + (i % 200) * INTERVAL '1 day')::date, 'v' || (i * 7919 % 1000) FROM generate_series(0, 399) AS g(i);
UPDATE upstream_fpd_u SET v = 'u' || v WHERE id % 13 = 0;
DELETE FROM upstream_fpd_u WHERE id % 17 = 0;
CREATE TEMP TABLE upstream_fpd_u_before AS SELECT * FROM upstream_fpd_u;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_fpd_u'::regclass) AS r;
SELECT (SELECT count(*) FROM (SELECT * FROM upstream_fpd_u_before EXCEPT ALL SELECT * FROM upstream_fpd_u) x) AS missing,
       (SELECT count(*) FROM (SELECT * FROM upstream_fpd_u EXCEPT ALL SELECT * FROM upstream_fpd_u_before) x) AS extra;
SELECT count(*), count(*) FILTER (WHERE v LIKE 'u%'), sum(id) FROM upstream_fpd_u;

-- eight partitions and a NULL partition, deletes only
CREATE TABLE upstream_fpd_p (part integer, i integer) USING ducklake;
CALL ducklake.set_partition('upstream_fpd_p'::regclass, 'part');
INSERT INTO upstream_fpd_p
SELECT CASE WHEN i % 9 = 8 THEN NULL ELSE i % 9 END, i FROM generate_series(0, 399) AS g(i);
DELETE FROM upstream_fpd_p WHERE i % 5 = 0;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_fpd_p'::regclass) AS r;
SELECT count(*), sum(i), count(*) FILTER (WHERE i % 5 = 0) FROM upstream_fpd_p;
SELECT count(*) AS data_files FROM ducklake.list_files('upstream_fpd_p'::regclass);

DROP TABLE upstream_fpd_t_before, upstream_fpd_t_update, upstream_fpd_t_update_after, upstream_fpd_u_before;
DROP TABLE upstream_fpd_t, upstream_fpd_u, upstream_fpd_p;
CALL ducklake.set_option('data_inlining_row_limit', 0);
