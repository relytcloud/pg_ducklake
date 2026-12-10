-- Upstream: test/sql/compaction/compaction_partition_spec_time_travel.test
-- Compacting files of an older partition spec keeps the schema of other tables at older snapshots.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_cpstt_a (id integer) USING ducklake;
INSERT INTO upstream_cpstt_a VALUES (42);
CREATE TABLE upstream_cpstt_b (id integer, p integer, q integer) USING ducklake;
CALL ducklake.set_partition('upstream_cpstt_b'::regclass, 'p');
INSERT INTO upstream_cpstt_b VALUES (1, 1, 1);
INSERT INTO upstream_cpstt_b VALUES (2, 1, 1);
ALTER TABLE upstream_cpstt_b ADD COLUMN r integer;
SELECT max(snapshot_id) AS before_extra FROM ducklake.ducklake_snapshot \gset
ALTER TABLE upstream_cpstt_a ADD COLUMN extra text;
CALL ducklake.set_partition('upstream_cpstt_b'::regclass, 'q');
SELECT * FROM ducklake.merge_adjacent_files('upstream_cpstt_b'::regclass);
SELECT * FROM ducklake.time_travel('upstream_cpstt_a', :before_extra);
SELECT * FROM upstream_cpstt_a;
SELECT * FROM upstream_cpstt_b ORDER BY id;
DROP TABLE upstream_cpstt_a, upstream_cpstt_b;
