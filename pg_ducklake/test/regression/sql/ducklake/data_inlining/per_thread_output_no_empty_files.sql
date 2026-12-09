-- Upstream: test/sql/data_inlining/per_thread_output_no_empty_files.test
CALL ducklake.set_option('data_inlining_row_limit', 10);
CALL ducklake.set_option('per_thread_output', true);
CREATE TABLE upstream_per_thread USING ducklake AS
SELECT i AS part_id, i * 10 AS v FROM generate_series(0, 3) AS g(i);
INSERT INTO upstream_per_thread SELECT 1 AS part_id, 99 AS v;
SELECT table_id AS tid FROM ducklake.ducklake_table
WHERE table_name = 'upstream_per_thread' AND end_snapshot IS NULL \gset
SELECT count(*) FROM ducklake.ducklake_data_file WHERE table_id = :tid;
SELECT part_id, v FROM upstream_per_thread ORDER BY part_id, v;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_per_thread'::regclass) AS r;
SELECT count(*), min(record_count) > 0 AS no_empty_file, sum(record_count)
FROM ducklake.ducklake_data_file WHERE table_id = :tid;
SELECT part_id, v FROM upstream_per_thread ORDER BY part_id, v;
INSERT INTO upstream_per_thread SELECT 7, r FROM generate_series(0, 10) AS g(r);
SELECT count(*) > 1 AS more_files, min(record_count) > 0 AS no_empty_file, sum(record_count)
FROM ducklake.ducklake_data_file WHERE table_id = :tid;
SELECT count(*) FROM upstream_per_thread;
DROP TABLE upstream_per_thread;
CALL ducklake.set_option('per_thread_output', false);
CALL ducklake.set_option('data_inlining_row_limit', 0);
