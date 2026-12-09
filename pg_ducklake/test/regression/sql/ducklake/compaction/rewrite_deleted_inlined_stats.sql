-- Upstream: test/sql/compaction/rewrite_deleted_inlined_stats.test
-- Rewriting data files while deleted inlined rows are still stored keeps MIN and MAX right after a flush.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_rdis_t (id integer) USING ducklake;
INSERT INTO upstream_rdis_t SELECT i FROM generate_series(50, 69) AS g(i);
INSERT INTO upstream_rdis_t VALUES (4);
DELETE FROM upstream_rdis_t WHERE id IN (4, 50);
SELECT * FROM ducklake.query($$
    SELECT files_processed FROM ducklake_rewrite_data_files('pgducklake', 'upstream_rdis_t', schema => 'public', delete_threshold => 0.0)
$$);
SELECT min(id), max(id), count(*) FROM upstream_rdis_t;
-- the flush writes the deleted inlined row to a file for time travel
SELECT * FROM ducklake.flush_inlined_data('upstream_rdis_t'::regclass);
SELECT min(id), max(id), count(*) FROM upstream_rdis_t;
-- live inlined rows next to a deleted one
CREATE TABLE upstream_rdis_m (id integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 100, 'upstream_rdis_m'::regclass);
INSERT INTO upstream_rdis_m SELECT i FROM generate_series(1, 200) AS g(i);
INSERT INTO upstream_rdis_m SELECT i FROM generate_series(201, 250) AS g(i);
DELETE FROM upstream_rdis_m WHERE id IN (1, 250);
SELECT * FROM ducklake.query($$
    SELECT files_processed FROM ducklake_rewrite_data_files('pgducklake', 'upstream_rdis_m', schema => 'public', delete_threshold => 0.0)
$$);
SELECT * FROM ducklake.flush_inlined_data('upstream_rdis_m'::regclass);
SELECT min(id), max(id), count(*) FROM upstream_rdis_m;
-- with only live inlined rows the rewrite still computes exact statistics
CREATE TABLE upstream_rdis_l (id integer) USING ducklake;
INSERT INTO upstream_rdis_l SELECT i FROM generate_series(50, 69) AS g(i);
INSERT INTO upstream_rdis_l VALUES (5);
DELETE FROM upstream_rdis_l WHERE id = 50;
SELECT * FROM ducklake.query($$
    SELECT files_processed FROM ducklake_rewrite_data_files('pgducklake', 'upstream_rdis_l', schema => 'public', delete_threshold => 0.0)
$$);
SELECT c.min_value, c.max_value, s.record_count
FROM ducklake.ducklake_table_column_stats c
JOIN ducklake.ducklake_table_stats s USING (table_id)
JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_rdis_l' AND t.end_snapshot IS NULL;
SELECT min(id), max(id), count(*) FROM upstream_rdis_l;
DROP TABLE upstream_rdis_t, upstream_rdis_m, upstream_rdis_l;
CALL ducklake.set_option('data_inlining_row_limit', 0);
