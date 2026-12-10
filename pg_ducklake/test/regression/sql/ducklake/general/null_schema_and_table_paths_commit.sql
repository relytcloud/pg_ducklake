-- Upstream: test/sql/general/null_schema_and_table_paths_commit.test
-- Commits and snapshot expiry in a schema and table without a stored path.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE SCHEMA upstream_npc_main;
CREATE SCHEMA upstream_npc_s1;
CREATE SCHEMA upstream_npc_s2;
CREATE TABLE upstream_npc_main.t USING ducklake AS SELECT 1 AS i;
CREATE TABLE upstream_npc_s1.u (i integer) USING ducklake;
CREATE TABLE upstream_npc_s2.v (i integer) USING ducklake;
SELECT value AS data_path FROM ducklake.options() WHERE option_name = 'data_path' \gset
SELECT t.table_id AS tid, s.path AS main_path, t.path AS table_path
FROM ducklake.ducklake_table t JOIN ducklake.ducklake_schema s USING (schema_id)
WHERE s.schema_name = 'upstream_npc_main' AND t.table_name = 't' AND t.end_snapshot IS NULL \gset

-- the first schema has no stored path, the second keeps its relative path, the third gets an absolute one
UPDATE ducklake.ducklake_data_file SET path = :'main_path' || :'table_path' || path WHERE table_id = :tid;
UPDATE ducklake.ducklake_table t SET path = NULL, path_is_relative = NULL
FROM ducklake.ducklake_schema s
WHERE s.schema_id = t.schema_id AND s.schema_name IN ('upstream_npc_main', 'upstream_npc_s1', 'upstream_npc_s2');
UPDATE ducklake.ducklake_schema SET path = NULL, path_is_relative = NULL WHERE schema_name = 'upstream_npc_main';
UPDATE ducklake.ducklake_schema SET path = :'data_path' || 'upstream_npc_abs/', path_is_relative = false
WHERE schema_name = 'upstream_npc_s2';
CALL ducklake.recycle_ddb();

INSERT INTO upstream_npc_main.t VALUES (2);
CREATE TABLE upstream_npc_main.t2 USING ducklake AS SELECT 42 AS j;
INSERT INTO upstream_npc_s1.u VALUES (3);
INSERT INTO upstream_npc_s2.v VALUES (4);
CALL ducklake.recycle_ddb();

SELECT (SELECT sum(i) FROM upstream_npc_main.t) AS t, (SELECT sum(j) FROM upstream_npc_main.t2) AS t2,
       (SELECT sum(i) FROM upstream_npc_s1.u) AS u, (SELECT sum(i) FROM upstream_npc_s2.v) AS v;
SELECT count(*) AS files_in_place FROM (
  SELECT r['data_file']::text AS data_file, 't2/' AS dir FROM ducklake.list_files('upstream_npc_main', 't2') r
  UNION ALL
  SELECT r['data_file']::text, 'upstream_npc_s1/' FROM ducklake.list_files('upstream_npc_s1', 'u') r
  UNION ALL
  SELECT r['data_file']::text, 'upstream_npc_abs/' FROM ducklake.list_files('upstream_npc_s2', 'v') r
) f WHERE starts_with(data_file, :'data_path' || dir);

SELECT string_agg('''' || r['data_file']::text || '''', ', ') AS t_files
FROM ducklake.list_files('upstream_npc_main', 't') r \gset
DROP TABLE upstream_npc_main.t;
SELECT count(*) > 0 AS expired
FROM ducklake.query($$SELECT * FROM ducklake_expire_snapshots('pgducklake', older_than => now())$$);
SELECT format('SELECT * FROM ducklake_cleanup_old_files(''pgducklake'', cleanup_all => true) WHERE path IN (%s)',
              :'t_files') AS cleanup_query,
       format('SELECT * FROM glob([%s])', :'t_files') AS glob_query \gset
SELECT count(*) AS present FROM ducklake.query(:'glob_query');
SELECT count(*) AS cleaned FROM ducklake.query(:'cleanup_query');
SELECT count(*) AS remaining FROM ducklake.query(:'glob_query');

DROP TABLE upstream_npc_main.t2;
DROP TABLE upstream_npc_s1.u;
DROP TABLE upstream_npc_s2.v;
UPDATE ducklake.ducklake_schema SET path = schema_name || '/', path_is_relative = true
WHERE schema_name IN ('upstream_npc_main', 'upstream_npc_s2');
CALL ducklake.recycle_ddb();
DROP SCHEMA upstream_npc_main;
DROP SCHEMA upstream_npc_s1;
DROP SCHEMA upstream_npc_s2;
