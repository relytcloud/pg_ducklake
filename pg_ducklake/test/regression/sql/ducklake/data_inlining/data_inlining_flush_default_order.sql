-- Upstream: test/sql/data_inlining/data_inlining_flush_default_order.test
CALL ducklake.set_option('data_inlining_row_limit', 1000);
CREATE TABLE upstream_flush_dorder (k bigint, x double precision) USING ducklake;
INSERT INTO upstream_flush_dorder SELECT r, r * 0.5 FROM generate_series(0, 99) AS g(r);
SELECT max(snapshot_id) AS vinsert FROM ducklake.ducklake_snapshot \gset
DELETE FROM upstream_flush_dorder WHERE k % 10 = 0;
SELECT ducklake.raw_query($$ SET default_order = 'DESC' $$);
SELECT sum(r['rows_flushed']::bigint) AS rows_flushed FROM ducklake.flush_inlined_data('upstream_flush_dorder'::regclass) AS r;
SELECT ducklake.raw_query($$ RESET default_order $$);
SELECT count(*), sum(x), count(*) FILTER (WHERE k % 10 = 0) FROM upstream_flush_dorder;
SELECT count(*), sum(r['x']::double precision)
FROM ducklake.time_travel('upstream_flush_dorder'::regclass, :vinsert) AS r;
SELECT count(*) AS data_files FROM ducklake.list_files('upstream_flush_dorder'::regclass);
DROP TABLE upstream_flush_dorder;
CALL ducklake.set_option('data_inlining_row_limit', 0);
