-- Upstream: test/sql/time_travel/time_travel_flushed_snapshot_filter.test
-- Filtered scans of flushed files where only some files need a snapshot filter.

CREATE TABLE upstream_tt_flushed (id integer, ts timestamp, b boolean) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 100, 'upstream_tt_flushed'::regclass);
CALL ducklake.set_partition('upstream_tt_flushed'::regclass, 'hour(ts)');
INSERT INTO upstream_tt_flushed VALUES (1, '2020-01-01 00:00:00', true), (2, '2020-01-01 01:00:00', true);
SELECT max(r['snapshot_id']::bigint) AS v3 FROM ducklake.snapshots() AS r \gset
INSERT INTO upstream_tt_flushed VALUES (3, '2021-01-01 00:00:00', true);
SELECT max(r['snapshot_id']::bigint) AS v4 FROM ducklake.snapshots() AS r \gset
-- the hour=0 file holds rows of both snapshots, the hour=1 file only rows of the first
SELECT count(*) > 0 AS flushed FROM ducklake.flush_inlined_data('upstream_tt_flushed'::regclass);

SELECT count(*) FROM ducklake.time_travel('upstream_tt_flushed'::regclass, :v3) AS r WHERE r['b']::boolean;
SELECT count(*) FROM ducklake.time_travel('upstream_tt_flushed'::regclass, :v3) AS r
WHERE r['b']::boolean AND r['id']::integer > 0;
SELECT format($$
  SELECT id, snapshot_id = %s AS first_snapshot FROM pgducklake.public.upstream_tt_flushed AT (VERSION => %s)
  WHERE b ORDER BY id $$, :v3, :v3) AS q \gset
SELECT * FROM ducklake.query(:'q');
SELECT format($$
  SELECT id FROM pgducklake.public.upstream_tt_flushed AT (VERSION => %s)
  WHERE b AND snapshot_id <= %s ORDER BY id $$, :v3, :v3) AS q \gset
SELECT * FROM ducklake.query(:'q');

INSERT INTO upstream_tt_flushed VALUES (4, '2022-01-01 00:00:00', true);
SELECT count(*) > 0 AS flushed FROM ducklake.flush_inlined_data('upstream_tt_flushed'::regclass);
SELECT max(r['snapshot_id']::bigint) AS vlast FROM ducklake.snapshots() AS r \gset
-- only the hour=0 file needs a lower snapshot filter
SELECT r['id']::integer AS id FROM ducklake.table_insertions('upstream_tt_flushed'::regclass, :v4, :vlast) AS r
WHERE r['b']::boolean ORDER BY 1;

DROP TABLE upstream_tt_flushed;
DELETE FROM ducklake.ducklake_metadata
WHERE key = 'data_inlining_row_limit' AND scope = 'table';
