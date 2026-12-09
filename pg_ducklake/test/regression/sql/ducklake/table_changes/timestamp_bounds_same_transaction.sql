-- Upstream: test/sql/table_changes/timestamp_bounds_same_transaction.test
CREATE TABLE upstream_ts_bounds (i integer) USING ducklake;
INSERT INTO upstream_ts_bounds VALUES (0);
SELECT max(snapshot_id) AS s1 FROM ducklake.ducklake_snapshot \gset
INSERT INTO upstream_ts_bounds VALUES (1);
INSERT INTO upstream_ts_bounds VALUES (2);
-- ta lies between the snapshots of the first and second insert, tb between the second and third, tc is the third
SELECT snapshot_time + interval '1 microsecond' AS ta FROM ducklake.ducklake_snapshot WHERE snapshot_id = :s1 \gset
SELECT snapshot_time + interval '1 microsecond' AS tb FROM ducklake.ducklake_snapshot WHERE snapshot_id = :s1 + 1 \gset
SELECT snapshot_time AS tc FROM ducklake.ducklake_snapshot WHERE snapshot_id = :s1 + 2 \gset
BEGIN;
SELECT array_agg(r['i']::integer ORDER BY r['i']::integer)
FROM ducklake.table_changes('upstream_ts_bounds'::regclass, :'ta'::timestamptz, :'tc'::timestamptz) AS r;
SELECT array_agg(r['i']::integer ORDER BY r['i']::integer)
FROM ducklake.time_travel('upstream_ts_bounds'::regclass, :'ta'::timestamptz) AS r;
COMMIT;
BEGIN;
SELECT array_agg(r['i']::integer ORDER BY r['i']::integer)
FROM ducklake.time_travel('upstream_ts_bounds'::regclass, :'ta'::timestamptz) AS r;
SELECT array_agg(r['i']::integer ORDER BY r['i']::integer)
FROM ducklake.table_changes('upstream_ts_bounds'::regclass, :'ta'::timestamptz, :'tc'::timestamptz) AS r;
COMMIT;
-- consecutive polls share their boundary, whose row is returned once
BEGIN;
SELECT array_agg(r['i']::integer ORDER BY r['i']::integer)
FROM ducklake.table_changes('upstream_ts_bounds'::regclass, :'ta'::timestamptz, :'tb'::timestamptz) AS r;
SELECT array_agg(r['i']::integer ORDER BY r['i']::integer)
FROM ducklake.table_changes('upstream_ts_bounds'::regclass, :'tb'::timestamptz, :'tc'::timestamptz) AS r;
COMMIT;
-- also within one statement
SELECT (SELECT array_agg(r['i']::integer ORDER BY r['i']::integer)
        FROM ducklake.table_changes('upstream_ts_bounds'::regclass, :'ta'::timestamptz, :'tc'::timestamptz) AS r) AS changes,
       (SELECT array_agg(r['i']::integer ORDER BY r['i']::integer)
        FROM ducklake.time_travel('upstream_ts_bounds'::regclass, :'ta'::timestamptz) AS r) AS at_ta;
DROP TABLE upstream_ts_bounds;
