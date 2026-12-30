-- Upstream: test/sql/time_travel/time_travel_null.test
-- A NULL version or timestamp gives a binder error instead of reading some snapshot.

CREATE TABLE upstream_time_travel_null (i integer) USING ducklake;
INSERT INTO upstream_time_travel_null VALUES (1);
SELECT max(r['snapshot_id']::bigint) AS vinsert FROM ducklake.snapshots() AS r \gset
\set VERBOSITY sqlstate
SELECT count(*) FROM ducklake.time_travel('upstream_time_travel_null'::regclass, NULL::bigint);
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Binder Error: Snapshot identifier cannot be NULL%' AS null_version_rejected;
SELECT count(*) FROM ducklake.time_travel('upstream_time_travel_null'::regclass, NULL::timestamptz);
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Binder Error: Snapshot identifier cannot be NULL%' AS null_timestamp_rejected;
SELECT count(*) FROM ducklake.table_insertions('upstream_time_travel_null'::regclass, NULL::bigint, :vinsert);
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Binder Error: Snapshot identifier cannot be NULL%' AS null_bound_rejected;
\set VERBOSITY default
SELECT count(*) FROM ducklake.time_travel('upstream_time_travel_null'::regclass, :vinsert);
DROP TABLE upstream_time_travel_null;
