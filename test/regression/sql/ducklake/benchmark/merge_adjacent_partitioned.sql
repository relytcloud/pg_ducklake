-- Upstream: test/sql/benchmark/merge_adjacent_partitioned.test
-- Partitioned merge layout and historical reads. The upstream restore of a copied DuckDB metadata file is not applicable.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_bench_merge_events (part integer, id bigint, v bigint) USING ducklake;
CALL ducklake.set_partition('upstream_bench_merge_events'::regclass, 'part');
INSERT INTO upstream_bench_merge_events
SELECT p, p * 12 + r, (p * 12 + r) * 3 + 7 FROM generate_series(0, 2) AS p, generate_series(0, 3) AS r;
SELECT max(snapshot_id) AS historical_snapshot FROM ducklake.ducklake_snapshot \gset
INSERT INTO upstream_bench_merge_events
SELECT p, p * 12 + r, (p * 12 + r) * 3 + 7 FROM generate_series(0, 2) AS p, generate_series(4, 7) AS r;
INSERT INTO upstream_bench_merge_events
SELECT p, p * 12 + r, (p * 12 + r) * 3 + 7 FROM generate_series(0, 2) AS p, generate_series(8, 11) AS r;
SELECT count(*) FROM ducklake.list_files('upstream_bench_merge_events'::regclass);
SELECT part, count(*), sum(id) FROM upstream_bench_merge_events GROUP BY part ORDER BY part;
CREATE TEMP TABLE upstream_bench_merge_premerge AS
SELECT ducklake.rowid() AS row_id, id, v FROM upstream_bench_merge_events;
SELECT sum(r['files_processed']::bigint) AS files_processed, sum(r['files_created']::bigint) AS files_created
FROM ducklake.merge_adjacent_files('upstream_bench_merge_events'::regclass) AS r;
-- Non-adjacent files in a partition need their row ids written explicitly.
CREATE TEMP TABLE upstream_bench_merge_postmerge AS
SELECT ducklake.rowid() AS row_id, id, v FROM upstream_bench_merge_events;
SELECT count(*) AS changed_rows
FROM (SELECT * FROM upstream_bench_merge_postmerge EXCEPT ALL SELECT * FROM upstream_bench_merge_premerge) AS d;
SELECT part, count(*), sum(id), sum(v) FROM upstream_bench_merge_events GROUP BY part ORDER BY part;
SELECT r['part']::integer AS part, count(*), sum(r['id']::bigint), sum(r['v']::bigint)
FROM ducklake.time_travel('upstream_bench_merge_events'::regclass, :historical_snapshot) AS r
GROUP BY 1 ORDER BY 1;
SELECT pv.partition_value, count(*)
FROM ducklake.ducklake_data_file df
JOIN ducklake.ducklake_file_partition_value pv USING (table_id, data_file_id)
JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_bench_merge_events' AND df.end_snapshot IS NULL
GROUP BY pv.partition_value ORDER BY pv.partition_value;
DROP TABLE upstream_bench_merge_premerge;
DROP TABLE upstream_bench_merge_postmerge;
DROP TABLE upstream_bench_merge_events;
