-- Upstream: test/sql/data_inlining/inlined_superseded_drop_failure.test
-- A foreign key on the superseded inlined table makes its drop fail.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_superseded_fk (x integer) USING ducklake;
INSERT INTO upstream_superseded_fk VALUES (1), (2);
ALTER TABLE upstream_superseded_fk ADD COLUMN y integer;
INSERT INTO upstream_superseded_fk VALUES (3, 3);
SELECT t.table_id AS tid FROM ducklake.ducklake_table t
WHERE t.table_name = 'upstream_superseded_fk' AND t.end_snapshot IS NULL \gset
SELECT format('ducklake.%I', table_name) AS old_inl FROM ducklake.ducklake_inlined_data_tables
WHERE table_id = :tid ORDER BY schema_version LIMIT 1 \gset
ALTER TABLE :old_inl ADD PRIMARY KEY (x);
CREATE TABLE upstream_superseded_fk_blocker (r integer REFERENCES :old_inl (x));
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_superseded_fk'::regclass) AS r;
SELECT * FROM upstream_superseded_fk ORDER BY x;
-- a flush with nothing to flush tries the drop again and still commits
SELECT count(*) AS flushed_tables FROM ducklake.flush_inlined_data('upstream_superseded_fk'::regclass);
SELECT count(*) AS registered, bool_or(format('ducklake.%I', table_name) = :'old_inl') AS has_superseded
FROM ducklake.ducklake_inlined_data_tables WHERE table_id = :tid;
DROP TABLE upstream_superseded_fk_blocker;
INSERT INTO upstream_superseded_fk VALUES (4, 4);
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_superseded_fk'::regclass) AS r;
SELECT count(*) AS registered, bool_or(format('ducklake.%I', table_name) = :'old_inl') AS has_superseded
FROM ducklake.ducklake_inlined_data_tables WHERE table_id = :tid;
SELECT to_regclass(:'old_inl') IS NULL AS superseded_dropped;
SELECT * FROM upstream_superseded_fk ORDER BY x;
DROP TABLE upstream_superseded_fk;
CALL ducklake.set_option('data_inlining_row_limit', 0);
