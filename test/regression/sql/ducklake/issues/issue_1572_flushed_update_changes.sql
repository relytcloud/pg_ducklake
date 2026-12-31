-- Upstream: test/sql/issues/issue_1572_flushed_update_changes.test
-- Flushing inlined updates does not change the deletions and changes of past snapshots.
CALL ducklake.set_option('data_inlining_row_limit', 5);
CREATE TABLE upstream_issue_1572_t (id integer, v text) USING ducklake;
INSERT INTO upstream_issue_1572_t VALUES (1, 'a');
SELECT max(snapshot_id) AS s0 FROM ducklake.ducklake_snapshot \gset
UPDATE upstream_issue_1572_t SET v = 'b';
UPDATE upstream_issue_1572_t SET v = 'c';
SELECT r['snapshot_id']::bigint - :s0 AS snapshot_offset, r['rowid']::bigint AS rowid,
       r['change_type']::text AS change_type, r['id']::integer AS id, r['v']::text AS v
FROM ducklake.table_changes('upstream_issue_1572_t'::regclass, :s0 + 1, :s0 + 2) AS r ORDER BY 1, 2, 3;
-- The flushed file holds every version of row 0.
SELECT count(*) >= 0 AS flushed FROM ducklake.flush_inlined_data('upstream_issue_1572_t'::regclass);
SELECT r['snapshot_id']::bigint - :s0 AS snapshot_offset, r['rowid']::bigint AS rowid, r['v']::text AS v
FROM ducklake.table_deletions('upstream_issue_1572_t'::regclass, :s0 + 1, :s0 + 2) AS r ORDER BY 1, 2, 3;
SELECT r['snapshot_id']::bigint - :s0 AS snapshot_offset, r['rowid']::bigint AS rowid,
       r['change_type']::text AS change_type, r['id']::integer AS id, r['v']::text AS v
FROM ducklake.table_changes('upstream_issue_1572_t'::regclass, :s0 + 1, :s0 + 2) AS r ORDER BY 1, 2, 3;
SELECT v FROM upstream_issue_1572_t;

-- Updates of two rows and a delete of an updated row.
CREATE TABLE upstream_issue_1572_u (id integer, v text) USING ducklake;
INSERT INTO upstream_issue_1572_u VALUES (1, 'a'), (2, 'x');
SELECT max(snapshot_id) AS s1 FROM ducklake.ducklake_snapshot \gset
UPDATE upstream_issue_1572_u SET v = 'b' WHERE id = 1;
UPDATE upstream_issue_1572_u SET v = 'y' WHERE id = 2;
UPDATE upstream_issue_1572_u SET v = 'c' WHERE id = 1;
DELETE FROM upstream_issue_1572_u WHERE id = 1;
SELECT count(*) >= 0 AS flushed FROM ducklake.flush_inlined_data('upstream_issue_1572_u'::regclass);
SELECT r['snapshot_id']::bigint - :s1 AS snapshot_offset, r['rowid']::bigint AS rowid,
       r['change_type']::text AS change_type, r['id']::integer AS id, r['v']::text AS v
FROM ducklake.table_changes('upstream_issue_1572_u'::regclass, :s1 + 1, :s1 + 4) AS r ORDER BY 1, 2, 3;
SELECT id, v FROM upstream_issue_1572_u;
DROP TABLE upstream_issue_1572_t;
DROP TABLE upstream_issue_1572_u;
CALL ducklake.set_option('data_inlining_row_limit', 0);
