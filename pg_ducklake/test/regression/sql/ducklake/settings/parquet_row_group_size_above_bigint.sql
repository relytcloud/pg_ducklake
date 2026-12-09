-- Upstream: test/sql/settings/parquet_row_group_size_above_bigint.test
-- Merges and checkpoints work with a row group size above the largest BIGINT.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_prgsab_t (id integer) USING ducklake;
CREATE TABLE upstream_prgsab_u (id integer) USING ducklake;
CALL ducklake.set_option('parquet_row_group_size', '18446744073709551615', 'upstream_prgsab_t'::regclass);
CALL ducklake.set_option('parquet_row_group_size_bytes', '10000000TB', 'upstream_prgsab_u'::regclass);
INSERT INTO upstream_prgsab_t VALUES (0);
INSERT INTO upstream_prgsab_u VALUES (0);
INSERT INTO upstream_prgsab_t VALUES (1);
INSERT INTO upstream_prgsab_u VALUES (1);
SELECT r['table_name'] AS table_name, r['files_processed'] AS files_processed, r['files_created'] AS files_created
FROM ducklake.merge_adjacent_files() AS r WHERE r['table_name']::text LIKE 'upstream_prgsab%' ORDER BY 1;
SELECT (SELECT count(*) FROM upstream_prgsab_t) AS t_rows, (SELECT count(*) FROM upstream_prgsab_u) AS u_rows,
       (SELECT count(*) FROM ducklake.list_files('upstream_prgsab_t'::regclass)) AS t_files,
       (SELECT count(*) FROM ducklake.list_files('upstream_prgsab_u'::regclass)) AS u_files;
-- the options stay in the catalog, so a later session checkpoints with them
INSERT INTO upstream_prgsab_t VALUES (2);
INSERT INTO upstream_prgsab_u VALUES (2);
CALL ducklake.recycle_ddb();
SELECT ducklake.raw_query('CHECKPOINT pgducklake');
SELECT (SELECT sum(id) FROM upstream_prgsab_t) AS t_sum, (SELECT sum(id) FROM upstream_prgsab_u) AS u_sum,
       (SELECT count(*) FROM ducklake.list_files('upstream_prgsab_t'::regclass)) AS t_files,
       (SELECT count(*) FROM ducklake.list_files('upstream_prgsab_u'::regclass)) AS u_files;
DROP TABLE upstream_prgsab_t, upstream_prgsab_u;
