-- Upstream: test/sql/benchmark/merge_into_upsert.test
-- A committed MERGE updates and inserts distinct keys. The upstream restore of a copied DuckDB metadata file is not applicable.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_bench_upsert_target USING ducklake AS
SELECT i AS id, i * 2 AS v, 'base_' || i AS payload FROM generate_series(0, 9) AS g(i);
SELECT max(snapshot_id) AS v1 FROM ducklake.ducklake_snapshot \gset
CREATE TEMP TABLE upstream_bench_upsert_source AS
SELECT i AS id, i * 3 + 1 AS v, 'upsert_' || i AS payload
FROM (SELECT g AS i FROM generate_series(0, 2) AS g UNION ALL SELECT g FROM generate_series(10, 12) AS g) AS s;
SELECT ducklake.raw_query($$
    SET VARIABLE upstream_table_dir = (
        SELECT regexp_replace(data_file, '[^/]*$', '')
        FROM ducklake_list_files('pgducklake', 'upstream_bench_upsert_target', schema => 'public'))
$$);
SELECT (SELECT count(*) FROM upstream_bench_upsert_target) AS rows,
       (SELECT count(*) FROM ducklake.list_files('upstream_bench_upsert_target'::regclass)) AS listed_files;
SELECT * FROM ducklake.query($$ SELECT count(*) AS files_on_disk FROM glob(getvariable('upstream_table_dir') || '*') $$);
\set QUIET off
MERGE INTO upstream_bench_upsert_target AS t USING upstream_bench_upsert_source AS s ON t.id = s.id
WHEN MATCHED THEN UPDATE SET v = s.v, payload = s.payload
WHEN NOT MATCHED THEN INSERT (id, v, payload) VALUES (s.id, s.v, s.payload);
\set QUIET on
SELECT count(*), count(DISTINCT id), sum(id), sum(v),
       count(*) FILTER (WHERE CASE WHEN id < 3 OR id >= 10
           THEN v IS DISTINCT FROM id * 3 + 1 OR payload IS DISTINCT FROM 'upsert_' || id
           ELSE v IS DISTINCT FROM id * 2 OR payload IS DISTINCT FROM 'base_' || id END) AS wrong_rows
FROM upstream_bench_upsert_target;
-- The MERGE writes new data and delete files.
SELECT * FROM ducklake.query($$ SELECT count(*) AS files_on_disk FROM glob(getvariable('upstream_table_dir') || '*') $$);
SELECT count(*) AS listed_files, count(r['delete_file']::text) AS delete_files
FROM ducklake.list_files('upstream_bench_upsert_target'::regclass) AS r;
SELECT count(*), sum(r['v']::bigint) FROM ducklake.time_travel('upstream_bench_upsert_target'::regclass, :v1) AS r;
SELECT max(snapshot_id) - :v1 AS merge_snapshots FROM ducklake.ducklake_snapshot;
SELECT ducklake.raw_query($$ RESET VARIABLE upstream_table_dir $$);
DROP TABLE upstream_bench_upsert_source;
DROP TABLE upstream_bench_upsert_target;
