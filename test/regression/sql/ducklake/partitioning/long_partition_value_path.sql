-- Upstream: test/sql/partitioning/long_partition_value_path.test
-- chr(21830) || chr(21697) is a two-character CJK string of 6 UTF-8 bytes (source files are ASCII only).
-- Omitted: GEOMETRY and typed VARIANT keys, CHECKPOINT, and a 300-byte column name (PostgreSQL identifiers are at most 63 bytes).
CREATE TABLE upstream_long_part_t (id integer, name text) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_long_part_t'::regclass);
CALL ducklake.set_partition('upstream_long_part_t'::regclass, 'name');
-- 90 bytes of UTF-8 are 270 bytes once url encoded
INSERT INTO upstream_long_part_t VALUES (1, repeat(chr(21830) || chr(21697), 15)), (2, repeat('x', 250)), (3, repeat('x', 251)), (4, 'short');
SELECT id, length(name), name = repeat(chr(21830) || chr(21697), 15) AS is_cjk, name = repeat('x', 251) AS is_x251
FROM upstream_long_part_t ORDER BY id;
SELECT * FROM ducklake.query($$
  SELECT count(*) FILTER (contains(data_file, hive_partition_component('name', repeat('x', 250)))) AS x250_plain,
         count(*) FILTER (contains(data_file, 'name=short')) AS short_plain,
         count(*) FILTER (contains(data_file, md5(hive_partition_component('name', repeat(chr(21830) || chr(21697), 15))))) AS cjk_md5,
         count(*) FILTER (contains(data_file, md5(hive_partition_component('name', repeat('x', 251))))) AS x251_md5
  FROM ducklake_list_files('pgducklake', 'upstream_long_part_t', schema => 'public') $$);
SELECT id FROM upstream_long_part_t WHERE name = repeat(chr(21830) || chr(21697), 15);
-- merging the files of a partition writes into the same directory
INSERT INTO upstream_long_part_t VALUES (5, repeat(chr(21830) || chr(21697), 15));
SELECT count(*) AS merged_tables FROM ducklake.merge_adjacent_files('upstream_long_part_t'::regclass);
SELECT * FROM ducklake.query($$
  SELECT count(*) AS files,
         count(*) FILTER (contains(data_file, md5(hive_partition_component('name', repeat(chr(21830) || chr(21697), 15))))) AS cjk_md5
  FROM ducklake_list_files('pgducklake', 'upstream_long_part_t', schema => 'public') $$);
SELECT id, length(name) FROM upstream_long_part_t WHERE name = repeat(chr(21830) || chr(21697), 15) ORDER BY id;

-- a flush of inlined rows
CREATE TABLE upstream_long_part_inlined (id integer, name text) USING ducklake;
CALL ducklake.set_partition('upstream_long_part_inlined'::regclass, 'name');
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_long_part_inlined'::regclass);
INSERT INTO upstream_long_part_inlined VALUES (1, repeat(chr(21830) || chr(21697), 15)), (2, 'short');
SELECT count(*) AS flushed_tables FROM ducklake.flush_inlined_data('upstream_long_part_inlined'::regclass);
SELECT count(*) FROM ducklake.list_files('upstream_long_part_inlined'::regclass);
SELECT id, length(name) FROM upstream_long_part_inlined ORDER BY id;

-- only the component that is too long is replaced
CREATE TABLE upstream_long_part_multi (a integer, b text) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_long_part_multi'::regclass);
CALL ducklake.set_partition('upstream_long_part_multi'::regclass, 'a', 'b');
INSERT INTO upstream_long_part_multi VALUES (1, repeat(chr(21830) || chr(21697), 15));
SELECT * FROM ducklake.query($$
  SELECT count(*) AS files FROM ducklake_list_files('pgducklake', 'upstream_long_part_multi', schema => 'public')
  WHERE contains(data_file, 'a=1/' || md5(hive_partition_component('b', repeat(chr(21830) || chr(21697), 15))) || '/') $$);

-- a transformed key next to a long value
CREATE TABLE upstream_long_part_transformed (d date, name text) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_long_part_transformed'::regclass);
CALL ducklake.set_partition('upstream_long_part_transformed'::regclass, 'year(d)', 'name');
INSERT INTO upstream_long_part_transformed VALUES (DATE '2024-05-01', repeat(chr(21830) || chr(21697), 15));
SELECT * FROM ducklake.query($$
  SELECT count(*) AS files FROM ducklake_list_files('pgducklake', 'upstream_long_part_transformed', schema => 'public')
  WHERE contains(data_file, 'year=2024/' || md5(hive_partition_component('name', repeat(chr(21830) || chr(21697), 15))) || '/') $$);
SELECT d, length(name) FROM upstream_long_part_transformed;

-- a later flush of inlined rows with a long value
INSERT INTO upstream_long_part_inlined VALUES (3, repeat(chr(21830) || chr(21697), 15));
SELECT count(*) AS flushed_tables FROM ducklake.flush_inlined_data('upstream_long_part_inlined'::regclass);
SELECT sum(f.record_count)
FROM ducklake.ducklake_data_file f
JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_long_part_inlined' AND t.end_snapshot IS NULL AND f.end_snapshot IS NULL;

DROP TABLE upstream_long_part_t, upstream_long_part_inlined, upstream_long_part_multi, upstream_long_part_transformed;
