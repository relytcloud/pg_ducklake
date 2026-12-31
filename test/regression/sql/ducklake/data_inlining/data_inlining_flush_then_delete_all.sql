-- Upstream: test/sql/data_inlining/data_inlining_flush_then_delete_all.test
CALL ducklake.set_option('data_inlining_row_limit', 500);
CREATE TABLE upstream_fda_a (id bigint, v integer) USING ducklake;
INSERT INTO upstream_fda_a VALUES (1, 10), (2, 20), (3, 30);
SELECT max(snapshot_id) AS va FROM ducklake.ducklake_snapshot \gset
BEGIN;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_fda_a'::regclass) AS r;
DELETE FROM upstream_fda_a WHERE v > 0;
COMMIT;
SELECT max(snapshot_id) AS va2 FROM ducklake.ducklake_snapshot \gset
SELECT :va2 = :va + 1 AS one_snapshot;
SELECT count(*) FROM upstream_fda_a;
SELECT r['id']::bigint AS id, r['v']::integer AS v
FROM ducklake.time_travel('upstream_fda_a'::regclass, :va) AS r ORDER BY 1;
SELECT r['snapshot_id']::bigint = :va2 AS in_commit_snapshot, r['change_type']::text AS change_type, r['id']::bigint AS id
FROM ducklake.table_changes('upstream_fda_a'::regclass, :va2, :va2) AS r ORDER BY 3;
SELECT * FROM ducklake.query($$
  SELECT changes['tables_deleted_from'] = changes['flushed_inlined'] AS deleted_and_flushed_same_table
  FROM ducklake_snapshots('pgducklake') ORDER BY snapshot_id DESC LIMIT 1
$$);

-- an update deletes every flushed row too
CREATE TABLE upstream_fda_b (id bigint, v integer) USING ducklake;
INSERT INTO upstream_fda_b VALUES (1, 10), (2, 20), (3, 30);
SELECT max(snapshot_id) AS vb FROM ducklake.ducklake_snapshot \gset
BEGIN;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_fda_b'::regclass) AS r;
UPDATE upstream_fda_b SET v = v + 1;
COMMIT;
SELECT * FROM upstream_fda_b ORDER BY id;
SELECT r['id']::bigint AS id, r['v']::integer AS v
FROM ducklake.time_travel('upstream_fda_b'::regclass, :vb) AS r ORDER BY 1;

-- the flush writes a file per partition
CREATE TABLE upstream_fda_c (id bigint, p integer) USING ducklake;
CALL ducklake.set_partition('upstream_fda_c'::regclass, 'p');
INSERT INTO upstream_fda_c VALUES (1, 1), (2, 1), (3, 2);
SELECT max(snapshot_id) AS vc FROM ducklake.ducklake_snapshot \gset
BEGIN;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_fda_c'::regclass) AS r;
DELETE FROM upstream_fda_c WHERE id = 3;
COMMIT;
SELECT * FROM upstream_fda_c ORDER BY id;
SELECT r['id']::bigint AS id, r['p']::integer AS p
FROM ducklake.time_travel('upstream_fda_c'::regclass, :vc) AS r ORDER BY 1;

-- the flushed file already has the deletes of earlier snapshots
CREATE TABLE upstream_fda_d (id bigint, v integer) USING ducklake;
INSERT INTO upstream_fda_d VALUES (1, 10), (2, 20), (3, 30);
SELECT max(snapshot_id) AS vd FROM ducklake.ducklake_snapshot \gset
DELETE FROM upstream_fda_d WHERE id = 1;
SELECT max(snapshot_id) AS vd2 FROM ducklake.ducklake_snapshot \gset
BEGIN;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_fda_d'::regclass) AS r;
DELETE FROM upstream_fda_d;
SELECT count(*) FROM upstream_fda_d;
COMMIT;
SELECT count(*) FROM upstream_fda_d;
SELECT r['id']::bigint AS id, r['v']::integer AS v
FROM ducklake.time_travel('upstream_fda_d'::regclass, :vd) AS r ORDER BY 1;
SELECT r['id']::bigint AS id, r['v']::integer AS v
FROM ducklake.time_travel('upstream_fda_d'::regclass, :vd2) AS r ORDER BY 1;

-- deletes a flush carries over from earlier snapshots are not deletes of the flushing transaction
CREATE TABLE upstream_fda_e (id bigint, v integer) USING ducklake;
INSERT INTO upstream_fda_e VALUES (1, 10), (2, 20), (3, 30);
DELETE FROM upstream_fda_e WHERE id = 1;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_fda_e'::regclass) AS r;
SELECT * FROM ducklake.query($$
  SELECT changes['tables_deleted_from'] IS NULL AS no_delete_change, len(changes['flushed_inlined']) AS flushed_tables
  FROM ducklake_snapshots('pgducklake') ORDER BY snapshot_id DESC LIMIT 1
$$);
SELECT * FROM upstream_fda_e ORDER BY id;

-- the transaction sees its own deletes of a flushed file
CREATE TABLE upstream_fda_f (id bigint, v integer) USING ducklake;
INSERT INTO upstream_fda_f VALUES (1, 10), (2, 20), (3, 30);
DELETE FROM upstream_fda_f WHERE id = 1;
BEGIN;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_fda_f'::regclass) AS r;
DELETE FROM upstream_fda_f WHERE id = 2;
SELECT * FROM upstream_fda_f ORDER BY id;
COMMIT;
SELECT * FROM upstream_fda_f ORDER BY id;

-- a deletion vector with deletes of a single snapshot keeps that snapshot in the metadata only
CREATE TABLE upstream_fda_g (id bigint, v integer) USING ducklake;
CALL ducklake.set_option('write_deletion_vectors', true, 'upstream_fda_g'::regclass);
INSERT INTO upstream_fda_g VALUES (1, 10), (2, 20), (3, 30);
DELETE FROM upstream_fda_g WHERE id = 1;
SELECT max(snapshot_id) AS vg FROM ducklake.ducklake_snapshot \gset
BEGIN;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_fda_g'::regclass) AS r;
DELETE FROM upstream_fda_g WHERE id = 2;
SELECT * FROM upstream_fda_g ORDER BY id;
COMMIT;
SELECT r['id']::bigint AS id, r['v']::integer AS v
FROM ducklake.time_travel('upstream_fda_g'::regclass, :vg) AS r ORDER BY 1;
SELECT * FROM upstream_fda_g ORDER BY id;

DROP TABLE upstream_fda_a, upstream_fda_b, upstream_fda_c, upstream_fda_d,
           upstream_fda_e, upstream_fda_f, upstream_fda_g;
DELETE FROM ducklake.ducklake_metadata WHERE key = 'write_deletion_vectors' AND scope = 'table';
CALL ducklake.set_option('data_inlining_row_limit', 0);
