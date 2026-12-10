-- Upstream: test/sql/data_inlining/flush_renamed_table_name.test
CALL ducklake.set_option('data_inlining_row_limit', 5);
CREATE TABLE upstream_flush_ren_t (i integer) USING ducklake;
INSERT INTO upstream_flush_ren_t VALUES (1), (2);
ALTER TABLE upstream_flush_ren_t RENAME TO upstream_flush_ren_t2;
SELECT r['schema_name']::text AS schema_name, r['table_name']::text AS table_name, r['rows_flushed']::bigint AS rows_flushed
FROM ducklake.flush_inlined_data() AS r WHERE r['table_name']::text LIKE 'upstream_flush_ren_%';

-- the old name is taken by a new table in the flushing transaction
CREATE TABLE upstream_flush_ren_v (i integer) USING ducklake;
CALL ducklake.set_sort('upstream_flush_ren_v'::regclass, 'i DESC');
INSERT INTO upstream_flush_ren_v VALUES (1), (3), (2);
ALTER TABLE upstream_flush_ren_v RENAME TO upstream_flush_ren_v2;
BEGIN;
CREATE TABLE upstream_flush_ren_v (j integer) USING ducklake;
SELECT r['schema_name']::text AS schema_name, r['table_name']::text AS table_name, r['rows_flushed']::bigint AS rows_flushed
FROM ducklake.flush_inlined_data() AS r WHERE r['table_name']::text LIKE 'upstream_flush_ren_%';
COMMIT;
SELECT array_agg(i ORDER BY frn) AS file_order
FROM (SELECT i, ducklake.file_row_number() AS frn FROM upstream_flush_ren_v2) AS x;
DROP TABLE upstream_flush_ren_t2, upstream_flush_ren_v, upstream_flush_ren_v2;
CALL ducklake.set_option('data_inlining_row_limit', 0);
