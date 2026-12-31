-- Upstream: test/sql/partitioning/reset_set_back_same_spec.test
-- The ducklake_add_data_files part is omitted: pg_ducklake does not expose add_data_files.
CREATE TABLE upstream_reset_set_back_t (id integer, v integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_reset_set_back_t'::regclass);
CALL ducklake.set_partition('upstream_reset_set_back_t'::regclass, 'id');
SELECT table_id AS tid FROM ducklake.ducklake_table WHERE table_name = 'upstream_reset_set_back_t' AND end_snapshot IS NULL \gset
INSERT INTO upstream_reset_set_back_t VALUES (1, 10);
BEGIN;
CALL ducklake.reset_partition('upstream_reset_set_back_t'::regclass);
CALL ducklake.set_partition('upstream_reset_set_back_t'::regclass, 'id');
INSERT INTO upstream_reset_set_back_t VALUES (2, 20);
INSERT INTO upstream_reset_set_back_t VALUES (2, 21);
COMMIT;
-- every file refers to a written spec, the committed one
SELECT count(*) FILTER (WHERE NOT EXISTS (SELECT 1 FROM ducklake.ducklake_partition_info p WHERE p.table_id = f.table_id AND p.partition_id = f.partition_id)) AS files_with_unknown_spec,
       count(DISTINCT partition_id) AS specs
FROM ducklake.ducklake_data_file f WHERE end_snapshot IS NULL AND table_id = :tid;
INSERT INTO upstream_reset_set_back_t VALUES (2, 22);
SELECT count(*) FILTER (WHERE NOT EXISTS (SELECT 1 FROM ducklake.ducklake_partition_info p WHERE p.table_id = f.table_id AND p.partition_id = f.partition_id)) AS files_with_unknown_spec,
       count(DISTINCT partition_id) AS specs
FROM ducklake.ducklake_data_file f WHERE end_snapshot IS NULL AND table_id = :tid;
-- the three files of partition 2 merge into one
SELECT r['table_name'] AS table_name, r['files_processed'] AS files_processed, r['files_created'] AS files_created
FROM ducklake.merge_adjacent_files('upstream_reset_set_back_t'::regclass) AS r;
SELECT * FROM upstream_reset_set_back_t ORDER BY v;
SELECT count(*) FROM upstream_reset_set_back_t WHERE id = 2;
-- an intermediate spec is kept for its files, the last one set back keeps the committed spec
BEGIN;
CALL ducklake.reset_partition('upstream_reset_set_back_t'::regclass);
CALL ducklake.set_partition('upstream_reset_set_back_t'::regclass, 'v');
INSERT INTO upstream_reset_set_back_t VALUES (5, 50);
CALL ducklake.set_partition('upstream_reset_set_back_t'::regclass, 'id');
INSERT INTO upstream_reset_set_back_t VALUES (6, 60);
COMMIT;
SELECT count(*) FILTER (WHERE NOT EXISTS (SELECT 1 FROM ducklake.ducklake_partition_info p WHERE p.table_id = f.table_id AND p.partition_id = f.partition_id)) AS files_with_unknown_spec,
       count(DISTINCT partition_id) AS specs
FROM ducklake.ducklake_data_file f WHERE end_snapshot IS NULL AND table_id = :tid;
SELECT * FROM upstream_reset_set_back_t WHERE id = 6;
-- inlined rows and deletes after the spec is set back
CREATE TABLE upstream_reset_set_back_b (id integer, v integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_reset_set_back_b'::regclass);
CALL ducklake.set_partition('upstream_reset_set_back_b'::regclass, 'bucket(4, id)');
INSERT INTO upstream_reset_set_back_b VALUES (1, 10);
BEGIN;
CALL ducklake.reset_partition('upstream_reset_set_back_b'::regclass);
CALL ducklake.set_partition('upstream_reset_set_back_b'::regclass, 'bucket(4, id)');
INSERT INTO upstream_reset_set_back_b VALUES (2, 20);
COMMIT;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_reset_set_back_b'::regclass);
INSERT INTO upstream_reset_set_back_b VALUES (3, 30);
DELETE FROM upstream_reset_set_back_b WHERE id = 2;
SELECT count(*) AS flushed_tables FROM ducklake.flush_inlined_data('upstream_reset_set_back_b'::regclass);
SELECT count(*) FILTER (WHERE NOT EXISTS (SELECT 1 FROM ducklake.ducklake_partition_info p WHERE p.table_id = f.table_id AND p.partition_id = f.partition_id)) AS files_with_unknown_spec,
       count(DISTINCT partition_id) AS specs
FROM ducklake.ducklake_data_file f
WHERE end_snapshot IS NULL AND table_id = (SELECT table_id FROM ducklake.ducklake_table WHERE table_name = 'upstream_reset_set_back_b');
SELECT * FROM upstream_reset_set_back_b ORDER BY id;
SELECT * FROM upstream_reset_set_back_b WHERE id = 3;
DROP TABLE upstream_reset_set_back_t, upstream_reset_set_back_b;
