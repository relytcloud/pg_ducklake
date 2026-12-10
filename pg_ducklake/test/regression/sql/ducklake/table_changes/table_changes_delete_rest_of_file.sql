-- Upstream: test/sql/table_changes/table_changes_delete_rest_of_file.test
CREATE TABLE upstream_del_rest_t (id integer, name text) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_del_rest_t'::regclass);
INSERT INTO upstream_del_rest_t VALUES (1, 'a'), (2, 'b');
SELECT max(snapshot_id) AS s1 FROM ducklake.ducklake_snapshot \gset
BEGIN;
DELETE FROM upstream_del_rest_t WHERE id = 1;
DELETE FROM upstream_del_rest_t WHERE id = 2;
COMMIT;
SELECT r['rowid'] AS rowid, r['change_type'] AS change_type, r['id'] AS id, r['name'] AS name
FROM ducklake.table_changes('upstream_del_rest_t'::regclass, :s1 + 1, :s1 + 1) AS r ORDER BY 1, 2;

-- upstream's second MERGE (WHEN NOT MATCHED BY SOURCE THEN DELETE) needs PostgreSQL 17; a DELETE removes the same row
CREATE TABLE upstream_del_rest_m (id integer, name text) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_del_rest_m'::regclass);
INSERT INTO upstream_del_rest_m VALUES (1, 'a'), (2, 'b');
CREATE TABLE upstream_del_rest_src (id integer, name text) USING ducklake;
INSERT INTO upstream_del_rest_src VALUES (1, 'A'), (3, 'c');
SELECT max(snapshot_id) AS s2 FROM ducklake.ducklake_snapshot \gset
BEGIN;
MERGE INTO upstream_del_rest_m AS t USING upstream_del_rest_src AS s ON t.id = s.id
  WHEN MATCHED THEN UPDATE SET name = s.name WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.name);
DELETE FROM upstream_del_rest_m WHERE id NOT IN (SELECT id FROM upstream_del_rest_src);
COMMIT;
SELECT r['rowid'] AS rowid, r['change_type'] AS change_type, r['id'] AS id, r['name'] AS name
FROM ducklake.table_changes('upstream_del_rest_m'::regclass, :s2 + 1, :s2 + 1) AS r ORDER BY 1, 2;
SELECT * FROM upstream_del_rest_m ORDER BY id;

CREATE TABLE upstream_del_rest_c (id bigint) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_del_rest_c'::regclass);
INSERT INTO upstream_del_rest_c SELECT g FROM generate_series(0, 3) AS g;
DELETE FROM upstream_del_rest_c WHERE id = 0;
SELECT max(snapshot_id) AS s3 FROM ducklake.ducklake_snapshot \gset
BEGIN;
DELETE FROM upstream_del_rest_c WHERE id = 1;
DELETE FROM upstream_del_rest_c WHERE id >= 2;
COMMIT;
SELECT r['rowid'] AS rowid, r['change_type'] AS change_type
FROM ducklake.table_changes('upstream_del_rest_c'::regclass, :s3, :s3) AS r ORDER BY 1;
SELECT r['rowid'] AS rowid, r['change_type'] AS change_type
FROM ducklake.table_changes('upstream_del_rest_c'::regclass, :s3 + 1, :s3 + 1) AS r ORDER BY 1;
SELECT count(*) FROM upstream_del_rest_c;
DROP TABLE upstream_del_rest_t, upstream_del_rest_m, upstream_del_rest_src, upstream_del_rest_c;
