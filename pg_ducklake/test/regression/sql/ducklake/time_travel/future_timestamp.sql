-- Upstream: test/sql/time_travel/future_timestamp.test
-- Skip: ATTACH ... SNAPSHOT_TIME does not exist, and the session TimeZone cases depend on the DuckDB instance time zone.
-- Reject time travel to future timestamps.

CREATE TABLE upstream_future_timestamp USING ducklake AS SELECT 42 AS i;
SELECT max(r['snapshot_time']::timestamptz)::text AS snapshot_time FROM ducklake.snapshots() AS r \gset

-- Timestamps at and after the latest snapshot are valid up to the present.
SELECT r['i']::integer AS i
FROM ducklake.time_travel('upstream_future_timestamp'::regclass, :'snapshot_time'::timestamptz) AS r;
SELECT r['i']::integer AS i FROM ducklake.time_travel('upstream_future_timestamp'::regclass, now()) AS r;

\set VERBOSITY sqlstate
SELECT count(*) FROM ducklake.time_travel('upstream_future_timestamp'::regclass, now() + interval '1 day');
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Cannot time travel to a future timestamp%' AS tomorrow_rejected;
SELECT count(*) FROM ducklake.time_travel('upstream_future_timestamp'::regclass, '9999-01-01 00:00:00+02'::timestamptz);
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Cannot time travel to a future timestamp%' AS far_future_rejected;
SELECT count(*) FROM ducklake.time_travel('upstream_future_timestamp'::regclass, timestamptz 'infinity');
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Cannot time travel to a future timestamp%' AS infinity_rejected;
-- Change-feed bounds use the same timestamp validation.
SELECT count(*) FROM ducklake.table_changes('upstream_future_timestamp'::regclass,
    :'snapshot_time'::timestamptz, now() + interval '1 day');
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Cannot time travel to a future timestamp%' AS change_feed_bound_rejected;
\set VERBOSITY default

DROP TABLE upstream_future_timestamp;
