-- Upstream: test/sql/benchmark/flush_inlined_data.test
-- A productive flush preserves history. The upstream restore of a copied DuckDB metadata file is not applicable.
CALL ducklake.set_option('data_inlining_row_limit', 100);
BEGIN;
CREATE TABLE upstream_bench_flush_i USING ducklake AS SELECT g AS id, g * 3 AS v FROM generate_series(0, 99) AS g;
CREATE TABLE upstream_bench_flush_f USING ducklake AS SELECT g AS id, g * 3 AS v FROM generate_series(0, 999) AS g;
COMMIT;
SELECT max(snapshot_id) AS v1 FROM ducklake.ducklake_snapshot \gset
SELECT table_id AS f_id FROM ducklake.ducklake_table
WHERE table_name = 'upstream_bench_flush_f' AND end_snapshot IS NULL \gset
SELECT table_id AS i_id FROM ducklake.ducklake_table
WHERE table_name = 'upstream_bench_flush_i' AND end_snapshot IS NULL \gset
DELETE FROM upstream_bench_flush_f WHERE id >= 850;
SELECT max(snapshot_id) AS v2 FROM ducklake.ducklake_snapshot \gset
DELETE FROM upstream_bench_flush_f WHERE id < 5;
SELECT max(snapshot_id) AS v3 FROM ducklake.ducklake_snapshot \gset
SELECT format('SELECT count(*) AS inlined_deletes FROM ducklake.ducklake_inlined_delete_%s', :f_id) AS count_inlined \gset
:count_inlined;
SELECT count(*) AS flushed_tables, sum(r['rows_flushed']::bigint) AS rows_flushed
FROM ducklake.flush_inlined_data() AS r WHERE r['table_name']::text LIKE 'upstream_bench_flush_%';
:count_inlined;
SELECT count(*), sum(delete_count) FROM ducklake.ducklake_delete_file WHERE table_id = :f_id AND end_snapshot IS NULL;
SELECT count(*), sum(record_count) FROM ducklake.ducklake_data_file
WHERE table_id IN (:f_id, :i_id) AND end_snapshot IS NULL;
SELECT count(*), sum(id), sum(v) FROM upstream_bench_flush_i;
SELECT count(*), sum(id), sum(v) FROM upstream_bench_flush_f;
SELECT count(*), sum(r['id']::bigint), sum(r['v']::bigint)
FROM ducklake.time_travel('upstream_bench_flush_i'::regclass, :v1) AS r;
SELECT count(*), sum(r['id']::bigint), sum(r['v']::bigint)
FROM ducklake.time_travel('upstream_bench_flush_f'::regclass, :v3) AS r;
SELECT count(*), sum(r['id']::bigint), sum(r['v']::bigint)
FROM ducklake.time_travel('upstream_bench_flush_f'::regclass, :v2) AS r;
SELECT count(*), sum(r['id']::bigint), sum(r['v']::bigint)
FROM ducklake.time_travel('upstream_bench_flush_f'::regclass, :v1) AS r;
SELECT max(snapshot_id) - :v3 AS flush_snapshots FROM ducklake.ducklake_snapshot;
DROP TABLE upstream_bench_flush_i;
DROP TABLE upstream_bench_flush_f;
CALL ducklake.set_option('data_inlining_row_limit', 0);
