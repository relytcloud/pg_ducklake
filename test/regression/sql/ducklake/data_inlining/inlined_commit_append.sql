-- Upstream: test/sql/data_inlining/inlined_commit_append.test
-- The DuckLakeMetadata query-log assertions are omitted: pg_ducklake writes inlined rows through SPI, not logged SQL text.
SET TIME ZONE 'UTC';
CALL ducklake.set_option('data_inlining_row_limit', 100000);
CREATE TABLE upstream_commit_append (
  a bigint, b integer, c double precision, d numeric(18,3), e date, f text, g timestamptz, h integer[]
) USING ducklake;
INSERT INTO upstream_commit_append
SELECT i, i, i::double precision / 7, (i::numeric / 3)::numeric(18,3),
       (TIMESTAMP '2000-01-01' + i * INTERVAL '1 day')::date, 'str' || i,
       TIMESTAMPTZ '2000-01-01 00:00:00+00' + i * INTERVAL '1 second', ARRAY[i, NULL]
FROM generate_series(0, 1999) AS r(i);
SELECT max(snapshot_id) AS vinsert FROM ducklake.ducklake_snapshot \gset
SELECT count(*) AS data_files FROM ducklake.list_files('upstream_commit_append'::regclass);
SELECT count(*), sum(a), sum(b), sum(c)::bigint, sum(d), max(e), count(DISTINCT f), max(g)
FROM upstream_commit_append;
SELECT ducklake.rowid(), a, b, c, d, e, f, g, h FROM upstream_commit_append WHERE a = 1999;
INSERT INTO upstream_commit_append VALUES (NULL, NULL, 'nan', NULL, NULL, 'quote''s', NULL, NULL);
SELECT max(snapshot_id) AS vnan FROM ducklake.ducklake_snapshot \gset
SELECT ducklake.rowid(), a, c, d, f, g, h FROM upstream_commit_append WHERE a IS NULL;

-- updated rows keep their row ids and rows inserted with them get new ones
BEGIN;
UPDATE upstream_commit_append SET f = f || '_u' WHERE a % 50 = 0;
INSERT INTO upstream_commit_append VALUES (2000, 2000, NULL, NULL, NULL, 'new', NULL, NULL);
COMMIT;
SELECT count(*), min(rid), max(rid)
FROM (SELECT ducklake.rowid() AS rid, f FROM upstream_commit_append) AS x WHERE f LIKE '%\_u';
SELECT ducklake.rowid(), f FROM upstream_commit_append WHERE a = 2000;
SELECT count(*), count(DISTINCT rid) FROM (SELECT ducklake.rowid() AS rid FROM upstream_commit_append) AS x;

-- the rows before the update are still visible to time travel
SELECT count(*), count(*) FILTER (WHERE r['f']::text LIKE '%\_u')
FROM ducklake.time_travel('upstream_commit_append'::regclass, :vnan) AS r;
SELECT sum(r['rows_flushed']::bigint) > 0 AS flushed FROM ducklake.flush_inlined_data('upstream_commit_append'::regclass) AS r;
SELECT count(*), sum(a), count(*) FILTER (WHERE f LIKE '%\_u'), max(rid)
FROM (SELECT ducklake.rowid() AS rid, a, f FROM upstream_commit_append) AS x;
DROP TABLE upstream_commit_append;
CALL ducklake.set_option('data_inlining_row_limit', 0);
RESET TIME ZONE;
