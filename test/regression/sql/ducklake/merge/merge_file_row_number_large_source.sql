-- Upstream: test/sql/merge/merge_file_row_number_large_source.test
-- A delete that joins another DuckLake table on file_row_number deletes the rows of its own table.
-- ducklake.file_row_number() names the row number of the only table in scope, so the source exposes its own as a column.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_merge_frn_s (a integer) USING ducklake;
INSERT INTO upstream_merge_frn_s SELECT g FROM generate_series(0, 99999) AS g;
-- the large source is scanned before the target
CREATE TABLE upstream_merge_frn_t (a integer) USING ducklake;
INSERT INTO upstream_merge_frn_t VALUES (10), (20);

MERGE INTO upstream_merge_frn_t AS t
USING (SELECT ducklake.file_row_number() AS row_number, a FROM upstream_merge_frn_s) AS s
ON ducklake.file_row_number() = s.row_number WHEN MATCHED THEN DELETE;
SELECT count(*) FROM upstream_merge_frn_t;

INSERT INTO upstream_merge_frn_t VALUES (30), (40);
MERGE INTO upstream_merge_frn_t AS t
USING (SELECT ducklake.file_row_number() AS row_number, a FROM upstream_merge_frn_s) AS s
ON ducklake.file_row_number() = s.row_number WHEN MATCHED THEN UPDATE SET a = t.a + s.a;
SELECT a FROM upstream_merge_frn_t ORDER BY a;

DELETE FROM upstream_merge_frn_t AS t
USING (SELECT ducklake.file_row_number() AS row_number, a FROM upstream_merge_frn_s) AS s
WHERE ducklake.file_row_number() = s.row_number AND s.a = 0;
SELECT a FROM upstream_merge_frn_t ORDER BY a;

-- both sides scan the target
MERGE INTO upstream_merge_frn_t AS t
USING (SELECT ducklake.file_row_number() AS row_number FROM upstream_merge_frn_t) AS s
ON ducklake.file_row_number() = s.row_number WHEN MATCHED THEN DELETE;
SELECT (SELECT count(*) FROM upstream_merge_frn_t) AS t, (SELECT count(*) FROM upstream_merge_frn_s) AS s;

-- a source that reads an older version of the target keeps the deletes made since
CREATE TABLE upstream_merge_frn_h (a integer) USING ducklake;
INSERT INTO upstream_merge_frn_h SELECT g FROM generate_series(0, 9) AS g;
DELETE FROM upstream_merge_frn_h WHERE a = 1;
SELECT max(snapshot_id) AS one_deleted FROM ducklake.ducklake_snapshot \gset
DELETE FROM upstream_merge_frn_h WHERE a = 2;
MERGE INTO upstream_merge_frn_h AS t
USING (SELECT ducklake.file_row_number() AS row_number
       FROM ducklake.time_travel('upstream_merge_frn_h'::regclass, :one_deleted)) AS s
ON ducklake.file_row_number() = s.row_number AND s.row_number = 5 WHEN MATCHED THEN DELETE;
SELECT a FROM upstream_merge_frn_h ORDER BY a;

-- the source scans the target with a filter that prunes one of its two files
CREATE TABLE upstream_merge_frn_two (a integer) USING ducklake;
INSERT INTO upstream_merge_frn_two SELECT g FROM generate_series(0, 9) AS g;
INSERT INTO upstream_merge_frn_two SELECT g FROM generate_series(100, 109) AS g;
MERGE INTO upstream_merge_frn_two AS t
USING (SELECT ducklake.file_row_number() AS row_number FROM upstream_merge_frn_two WHERE a >= 100) AS s
ON ducklake.file_row_number() = s.row_number WHEN MATCHED THEN DELETE;
SELECT count(*) FROM upstream_merge_frn_two;

DROP TABLE upstream_merge_frn_two;
DROP TABLE upstream_merge_frn_h;
DROP TABLE upstream_merge_frn_t;
DROP TABLE upstream_merge_frn_s;
