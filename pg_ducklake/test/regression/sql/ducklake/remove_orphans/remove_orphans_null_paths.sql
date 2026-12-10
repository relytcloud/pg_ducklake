-- Upstream: test/sql/remove_orphans/remove_orphans_null_paths.test
-- The orphan cleanup keeps the files of a schema and table without a stored path.

CREATE SCHEMA upstream_orphans_null;
CREATE TABLE upstream_orphans_null.t (i integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_orphans_null.t'::regclass);
INSERT INTO upstream_orphans_null.t VALUES (42);
SELECT t.table_id AS tid, s.schema_id AS sid, s.path AS spath, t.path AS tpath, s.path || t.path AS rel_dir
FROM ducklake.ducklake_table t JOIN ducklake.ducklake_schema s USING (schema_id)
WHERE s.schema_name = 'upstream_orphans_null' AND t.end_snapshot IS NULL \gset
UPDATE ducklake.ducklake_schema SET path = NULL, path_is_relative = NULL WHERE schema_id = :sid;
UPDATE ducklake.ducklake_table SET path = NULL, path_is_relative = NULL WHERE table_id = :tid;
UPDATE ducklake.ducklake_data_file SET path = :'rel_dir' || path WHERE table_id = :tid AND path_is_relative;
CALL ducklake.recycle_ddb();

SELECT count(*) FROM ducklake.cleanup_orphaned_files() AS r
WHERE r['path']::text LIKE '%upstream_orphans_null%';
SELECT sum(i) FROM upstream_orphans_null.t;

UPDATE ducklake.ducklake_schema SET path = :'spath', path_is_relative = true WHERE schema_id = :sid;
UPDATE ducklake.ducklake_table SET path = :'tpath', path_is_relative = true WHERE table_id = :tid;
UPDATE ducklake.ducklake_data_file SET path = substr(path, length(:'rel_dir') + 1) WHERE table_id = :tid AND path_is_relative;
CALL ducklake.recycle_ddb();
SELECT sum(i) FROM upstream_orphans_null.t;
DROP SCHEMA upstream_orphans_null CASCADE;
DELETE FROM ducklake.ducklake_metadata
WHERE key = 'data_inlining_row_limit' AND scope = 'table';
