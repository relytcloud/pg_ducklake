-- Upstream: test/sql/data_inlining/inlined_superseded_drop_failure_postgres.test
-- A view on the superseded inlined table makes its drop fail.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_superseded_view (x integer) USING ducklake;
INSERT INTO upstream_superseded_view VALUES (1), (2);
ALTER TABLE upstream_superseded_view ADD COLUMN y integer;
INSERT INTO upstream_superseded_view VALUES (3, 3);
SELECT t.table_id AS tid FROM ducklake.ducklake_table t
WHERE t.table_name = 'upstream_superseded_view' AND t.end_snapshot IS NULL \gset
SELECT format('ducklake.%I', table_name) AS old_inl FROM ducklake.ducklake_inlined_data_tables
WHERE table_id = :tid ORDER BY schema_version LIMIT 1 \gset
CREATE VIEW upstream_superseded_view_blocker AS SELECT * FROM :old_inl;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_superseded_view'::regclass) AS r;
SELECT * FROM upstream_superseded_view ORDER BY x;
-- a flush with nothing to flush tries the drop again and still commits
SELECT count(*) AS flushed_tables FROM ducklake.flush_inlined_data('upstream_superseded_view'::regclass);
SELECT count(*) AS registered, bool_or(format('ducklake.%I', table_name) = :'old_inl') AS has_superseded
FROM ducklake.ducklake_inlined_data_tables WHERE table_id = :tid;
DROP VIEW upstream_superseded_view_blocker;
INSERT INTO upstream_superseded_view VALUES (4, 4);
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_superseded_view'::regclass) AS r;
SELECT count(*) AS registered, bool_or(format('ducklake.%I', table_name) = :'old_inl') AS has_superseded
FROM ducklake.ducklake_inlined_data_tables WHERE table_id = :tid;
SELECT to_regclass(:'old_inl') IS NULL AS superseded_dropped;
SELECT * FROM upstream_superseded_view ORDER BY x;
DROP TABLE upstream_superseded_view;
CALL ducklake.set_option('data_inlining_row_limit', 0);
