-- Upstream: test/sql/partitioning/spec_set_reset_set.test
CREATE TABLE upstream_spec_srs_t (a integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_spec_srs_t'::regclass);
BEGIN;
CALL ducklake.set_sort('upstream_spec_srs_t'::regclass, 'a');
CALL ducklake.reset_sort('upstream_spec_srs_t'::regclass);
CALL ducklake.set_sort('upstream_spec_srs_t'::regclass, 'a');
COMMIT;
SELECT count(*) FROM ducklake.ducklake_sort_info
WHERE end_snapshot IS NULL AND table_id = (SELECT table_id FROM ducklake.ducklake_table WHERE table_name = 'upstream_spec_srs_t');
INSERT INTO upstream_spec_srs_t VALUES (3), (1), (2);
SELECT array_agg(a ORDER BY rn) AS file_order FROM (SELECT a, ducklake.file_row_number() AS rn FROM upstream_spec_srs_t) s;

CREATE TABLE upstream_spec_srs_u (a integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_spec_srs_u'::regclass);
BEGIN;
CALL ducklake.set_partition('upstream_spec_srs_u'::regclass, 'a');
CALL ducklake.reset_partition('upstream_spec_srs_u'::regclass);
CALL ducklake.set_partition('upstream_spec_srs_u'::regclass, 'a');
INSERT INTO upstream_spec_srs_u VALUES (1);
COMMIT;
SELECT table_id AS uid FROM ducklake.ducklake_table WHERE table_name = 'upstream_spec_srs_u' AND end_snapshot IS NULL \gset
SELECT count(*) FROM ducklake.ducklake_partition_info WHERE end_snapshot IS NULL AND table_id = :uid;
INSERT INTO upstream_spec_srs_u VALUES (2);
SELECT count(*), bool_and(partition_id IN (SELECT partition_id FROM ducklake.ducklake_partition_info WHERE end_snapshot IS NULL AND table_id = :uid)) AS all_files_use_active_spec
FROM ducklake.ducklake_data_file WHERE table_id = :uid;
SELECT count(*) FROM ducklake.ducklake_data_file WHERE table_id = :uid AND path LIKE '%a=2%';

-- a reset that ends the transaction still leaves a table without a spec
CREATE TABLE upstream_spec_srs_v (a integer) USING ducklake;
BEGIN;
CALL ducklake.set_sort('upstream_spec_srs_v'::regclass, 'a');
CALL ducklake.set_partition('upstream_spec_srs_v'::regclass, 'a');
CALL ducklake.reset_sort('upstream_spec_srs_v'::regclass);
CALL ducklake.reset_partition('upstream_spec_srs_v'::regclass);
COMMIT;
SELECT table_id AS vid FROM ducklake.ducklake_table WHERE table_name = 'upstream_spec_srs_v' AND end_snapshot IS NULL \gset
SELECT (SELECT count(*) FROM ducklake.ducklake_sort_info WHERE end_snapshot IS NULL AND table_id = :vid) AS sort_specs,
       (SELECT count(*) FROM ducklake.ducklake_partition_info WHERE end_snapshot IS NULL AND table_id = :vid) AS partition_specs;
DROP TABLE upstream_spec_srs_t, upstream_spec_srs_u, upstream_spec_srs_v;
