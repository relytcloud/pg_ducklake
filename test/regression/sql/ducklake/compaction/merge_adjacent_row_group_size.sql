-- Upstream: test/sql/compaction/merge_adjacent_row_group_size.test
-- Merging adjacent files writes row groups of the size the table options set, as inserts do.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE SCHEMA upstream_marg;
CREATE TABLE upstream_marg.t (id bigint, h text) USING ducklake;
CALL ducklake.set_option('parquet_row_group_size', '5000', 'upstream_marg.t'::regclass);
INSERT INTO upstream_marg.t SELECT i, md5(i::text) FROM generate_series(0, 19999) AS g(i);
SELECT max(snapshot_id) AS first_snapshot FROM ducklake.ducklake_snapshot \gset
INSERT INTO upstream_marg.t SELECT i, md5(i::text) FROM generate_series(20000, 39999) AS g(i);
INSERT INTO upstream_marg.t SELECT i, md5(i::text) FROM generate_series(40000, 59999) AS g(i);
SELECT ducklake.raw_query($$ SET VARIABLE upstream_marg_files = (SELECT list(data_file) FROM ducklake_list_files('pgducklake', 't', schema => 'upstream_marg')) $$);
SELECT ducklake.raw_query($$ SET VARIABLE upstream_marg_rows = (SELECT max(row_group_num_rows) FROM parquet_metadata(getvariable('upstream_marg_files'))) $$);
SELECT * FROM ducklake.query($$ SELECT getvariable('upstream_marg_rows') < 20000 AS small_row_groups $$);
SELECT md5(string_agg(ducklake.rowid() || ':' || id || ':' || h, ',' ORDER BY ducklake.rowid())) AS rows_before FROM upstream_marg.t \gset
SELECT * FROM ducklake.query($$
    SELECT files_processed, files_created
    FROM ducklake_merge_adjacent_files('pgducklake', 't', schema => 'upstream_marg', min_file_size => 1, max_file_size => 536870912)
$$);
-- the rows, their row ids and the history are the same
SELECT md5(string_agg(ducklake.rowid() || ':' || id || ':' || h, ',' ORDER BY ducklake.rowid())) = :'rows_before' AS same_rows, count(*)
FROM upstream_marg.t;
SELECT count(*) FROM ducklake.time_travel('upstream_marg', 't', :first_snapshot);
SELECT ducklake.raw_query($$ SET VARIABLE upstream_marg_files = (SELECT list(data_file) FROM ducklake_list_files('pgducklake', 't', schema => 'upstream_marg')) $$);
SELECT * FROM ducklake.query($$
    SELECT len(getvariable('upstream_marg_files')) AS files, max(row_group_num_rows) <= getvariable('upstream_marg_rows') AS small_row_groups
    FROM parquet_metadata(getvariable('upstream_marg_files'))
$$);
SELECT count(*), sum(id) FROM upstream_marg.t;
-- the byte option of a table applies to merges as well
CREATE TABLE upstream_marg.b (id bigint, h text) USING ducklake;
CALL ducklake.set_option('parquet_row_group_size_bytes', '200KB', 'upstream_marg.b'::regclass);
SELECT ducklake.raw_query('SET preserve_insertion_order = false');
INSERT INTO upstream_marg.b SELECT i, md5(i::text) FROM generate_series(0, 19999) AS g(i);
INSERT INTO upstream_marg.b SELECT i, md5(i::text) FROM generate_series(20000, 39999) AS g(i);
INSERT INTO upstream_marg.b SELECT i, md5(i::text) FROM generate_series(40000, 59999) AS g(i);
SELECT ducklake.raw_query($$ SET VARIABLE upstream_marg_files = (SELECT list(data_file) FROM ducklake_list_files('pgducklake', 'b', schema => 'upstream_marg')) $$);
SELECT ducklake.raw_query($$ SET VARIABLE upstream_marg_rows = (SELECT max(row_group_num_rows) FROM parquet_metadata(getvariable('upstream_marg_files'))) $$);
SELECT * FROM ducklake.query($$ SELECT getvariable('upstream_marg_rows') < 20000 AS small_row_groups $$);
SELECT * FROM ducklake.query($$
    SELECT files_processed, files_created
    FROM ducklake_merge_adjacent_files('pgducklake', 'b', schema => 'upstream_marg', min_file_size => 1, max_file_size => 536870912)
$$);
SELECT ducklake.raw_query($$ SET VARIABLE upstream_marg_files = (SELECT list(data_file) FROM ducklake_list_files('pgducklake', 'b', schema => 'upstream_marg')) $$);
SELECT * FROM ducklake.query($$
    SELECT len(getvariable('upstream_marg_files')) AS files, max(row_group_num_rows) <= getvariable('upstream_marg_rows') AS small_row_groups
    FROM parquet_metadata(getvariable('upstream_marg_files'))
$$);
SELECT count(*), sum(id) FROM upstream_marg.b;
SELECT ducklake.raw_query('RESET preserve_insertion_order');
-- a rewrite and a flush use the row group options of the schema
CALL ducklake.set_option('parquet_row_group_size', '5000', 'upstream_marg'::regnamespace);
CREATE TABLE upstream_marg.r (id bigint, h text) USING ducklake;
INSERT INTO upstream_marg.r SELECT i, md5(i::text) FROM generate_series(0, 59999) AS g(i);
DELETE FROM upstream_marg.r WHERE id % 10 = 0;
SELECT * FROM ducklake.query($$
    SELECT files_processed, files_created
    FROM ducklake_rewrite_data_files('pgducklake', 'r', schema => 'upstream_marg', delete_threshold => 0)
$$);
SELECT ducklake.raw_query($$ SET VARIABLE upstream_marg_files = (SELECT list(data_file) FROM ducklake_list_files('pgducklake', 'r', schema => 'upstream_marg')) $$);
SELECT * FROM ducklake.query($$
    SELECT count(*) > 0 AS has_row_groups, max(row_group_num_rows) < 10000 AS small_row_groups
    FROM parquet_metadata(getvariable('upstream_marg_files'))
$$);
SELECT count(*) FROM upstream_marg.r;
CREATE TABLE upstream_marg.f (id bigint, h text) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 100000, 'upstream_marg.f'::regclass);
INSERT INTO upstream_marg.f SELECT i, md5(i::text) FROM generate_series(0, 59999) AS g(i);
SELECT * FROM ducklake.flush_inlined_data('upstream_marg.f'::regclass);
SELECT ducklake.raw_query($$ SET VARIABLE upstream_marg_files = (SELECT list(data_file) FROM ducklake_list_files('pgducklake', 'f', schema => 'upstream_marg')) $$);
SELECT * FROM ducklake.query($$
    SELECT count(*) > 0 AS has_row_groups, max(row_group_num_rows) < 10000 AS small_row_groups
    FROM parquet_metadata(getvariable('upstream_marg_files'))
$$);
SELECT count(*) FROM upstream_marg.f;
SELECT ducklake.raw_query('RESET VARIABLE upstream_marg_files');
SELECT ducklake.raw_query('RESET VARIABLE upstream_marg_rows');
DROP TABLE upstream_marg.t, upstream_marg.b, upstream_marg.r, upstream_marg.f;
DROP SCHEMA upstream_marg;
