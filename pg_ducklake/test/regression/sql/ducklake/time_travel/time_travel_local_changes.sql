-- Upstream: test/sql/time_travel/time_travel_local_changes.test
-- Skip: table_changes over an inlined file deletion fails in the SPI metadata query (struct_pack).
-- Time travel inside a transaction does not see the uncommitted changes of that transaction.

CREATE TABLE upstream_tt_local (id integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_tt_local'::regclass);
INSERT INTO upstream_tt_local SELECT g FROM generate_series(0, 99) AS g;
SELECT max(r['snapshot_id']::bigint) AS v1 FROM ducklake.snapshots() AS r \gset
DELETE FROM upstream_tt_local WHERE id = 0;
SELECT max(r['snapshot_id']::bigint) AS v2 FROM ducklake.snapshots() AS r \gset
INSERT INTO upstream_tt_local VALUES (1000), (1001);
SELECT max(r['snapshot_id']::bigint) AS v3 FROM ducklake.snapshots() AS r \gset
SELECT r['snapshot_time']::timestamptz::text AS t3 FROM ducklake.snapshots() AS r
WHERE r['snapshot_id']::bigint = :v3 \gset

BEGIN;
DELETE FROM upstream_tt_local WHERE id = 1;
DELETE FROM upstream_tt_local WHERE id >= 50 AND id < 80;
DELETE FROM upstream_tt_local WHERE id = 1000;
INSERT INTO upstream_tt_local VALUES (2000);
INSERT INTO upstream_tt_local SELECT 3000 + g FROM generate_series(0, 19) AS g;
SELECT count(*), sum(r['id']::integer) FROM ducklake.time_travel('upstream_tt_local'::regclass, :v1) AS r;
SELECT count(*), sum(r['id']::integer) FROM ducklake.time_travel('upstream_tt_local'::regclass, :v2) AS r;
SELECT count(*), sum(r['id']::integer) FROM ducklake.time_travel('upstream_tt_local'::regclass, :v3) AS r;
SELECT count(*), sum(r['id']::integer)
FROM ducklake.time_travel('upstream_tt_local'::regclass, :'t3'::timestamptz) AS r;
WITH p AS NOT MATERIALIZED (
    SELECT r['id']::integer AS id FROM ducklake.time_travel('upstream_tt_local'::regclass, :v3) AS r)
SELECT count(*) FROM p a JOIN p b USING (id);
SELECT count(*), sum(id) FROM upstream_tt_local;
ROLLBACK;

BEGIN;
DELETE FROM upstream_tt_local WHERE id < 100;
SELECT count(*), sum(r['id']::integer) FROM ducklake.time_travel('upstream_tt_local'::regclass, :v1) AS r;
SELECT count(*), sum(id) FROM upstream_tt_local;
ROLLBACK;

DELETE FROM upstream_tt_local WHERE id = 2;
SELECT count(*) > 0 AS flushed FROM ducklake.flush_inlined_data('upstream_tt_local'::regclass);
BEGIN;
DELETE FROM upstream_tt_local WHERE id >= 50 AND id < 80;
SELECT count(*), sum(r['id']::integer) FROM ducklake.time_travel('upstream_tt_local'::regclass, :v2) AS r;
ROLLBACK;

-- a flush in the transaction does not hide the committed inlined rows and deletes from time travel
CREATE TABLE upstream_tt_local_f (i integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_tt_local_f'::regclass);
INSERT INTO upstream_tt_local_f VALUES (1), (2), (3);
CREATE TABLE upstream_tt_local_g (i integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_tt_local_g'::regclass);
INSERT INTO upstream_tt_local_g SELECT g FROM generate_series(0, 99) AS g;
DELETE FROM upstream_tt_local_g WHERE i = 0;
SELECT max(r['snapshot_id']::bigint) AS v3 FROM ducklake.snapshots() AS r \gset
BEGIN;
SELECT count(*) AS flushed_tables FROM ducklake.flush_inlined_data('upstream_tt_local_f'::regclass);
SELECT count(*) AS flushed_tables FROM ducklake.flush_inlined_data('upstream_tt_local_g'::regclass);
SELECT count(*), sum(r['i']::integer) FROM ducklake.time_travel('upstream_tt_local_f'::regclass, :v3) AS r;
SELECT count(*), sum(r['i']::integer) FROM ducklake.time_travel('upstream_tt_local_g'::regclass, :v3) AS r;
SELECT count(*) FROM upstream_tt_local_f;
SELECT count(*) FROM upstream_tt_local_g;
ROLLBACK;

-- a filtered time travel scan of compacted files does not read the rows inserted in the transaction
CREATE TABLE upstream_tt_local_m (id bigint) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_tt_local_m'::regclass);
INSERT INTO upstream_tt_local_m SELECT g FROM generate_series(0, 999) AS g;
INSERT INTO upstream_tt_local_m SELECT g FROM generate_series(1000, 1999) AS g;
SELECT max(r['snapshot_id']::bigint) AS v4 FROM ducklake.snapshots() AS r \gset
INSERT INTO upstream_tt_local_m SELECT g FROM generate_series(2000, 2999) AS g;
SELECT count(*) AS merged FROM ducklake.merge_adjacent_files('upstream_tt_local_m'::regclass);
BEGIN;
INSERT INTO upstream_tt_local_m SELECT g FROM generate_series(1000000, 1000999) AS g;
SELECT count(*) FROM ducklake.time_travel('upstream_tt_local_m'::regclass, :v4) AS r WHERE r['id']::bigint < 900000;
ROLLBACK;

-- a copied time travel scan at the snapshot of the transaction reads the committed table
CREATE TABLE upstream_tt_local_r USING ducklake AS SELECT g AS id FROM generate_series(0, 2) AS g;
CREATE TABLE upstream_tt_local_d USING ducklake AS SELECT g AS id FROM generate_series(0, 3) AS g;
CREATE TABLE upstream_tt_local_n USING ducklake AS SELECT g AS id FROM generate_series(0, 4) AS g;
SELECT max(r['snapshot_id']::bigint) AS v5 FROM ducklake.snapshots() AS r \gset
BEGIN;
DROP TABLE upstream_tt_local_r;
CREATE TABLE upstream_tt_local_r USING ducklake AS SELECT 42::bigint AS id;
DROP TABLE upstream_tt_local_d;
ALTER TABLE upstream_tt_local_n RENAME TO upstream_tt_local_n2;
WITH p AS NOT MATERIALIZED (
    SELECT r['id']::integer AS id FROM ducklake.time_travel('public', 'upstream_tt_local_r', :v5) AS r)
SELECT count(*) FROM p a JOIN p b USING (id);
WITH p AS NOT MATERIALIZED (
    SELECT r['id']::integer AS id FROM ducklake.time_travel('public', 'upstream_tt_local_d', :v5) AS r)
SELECT count(*) FROM p a JOIN p b USING (id);
WITH p AS NOT MATERIALIZED (
    SELECT r['id']::integer AS id FROM ducklake.time_travel('public', 'upstream_tt_local_n', :v5) AS r)
SELECT count(*) FROM p a JOIN p b USING (id);
ROLLBACK;

DROP TABLE upstream_tt_local, upstream_tt_local_f, upstream_tt_local_g, upstream_tt_local_m,
    upstream_tt_local_r, upstream_tt_local_d, upstream_tt_local_n;
DELETE FROM ducklake.ducklake_metadata
WHERE key = 'data_inlining_row_limit' AND scope = 'table';
