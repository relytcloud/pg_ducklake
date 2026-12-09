-- Upstream: test/sql/benchmark/wide_table_insert_commits.test
-- Wide Parquet commits preserve the schema and commit boundaries. The upstream restore of a copied DuckDB metadata file is not applicable.
CALL ducklake.set_option('data_inlining_row_limit', 0);
SELECT format('CREATE TEMP TABLE upstream_bench_wide_source AS SELECT %s FROM generate_series(0, 7) AS t(i)',
              string_agg(format('CAST(i + %s AS %s) AS c%s', j,
                                (ARRAY['bigint', 'double precision', 'text'])[j % 3 + 1], j), ', ' ORDER BY j))
       AS create_source
FROM generate_series(0, 119) AS j \gset
:create_source;
CREATE TABLE upstream_bench_wide USING ducklake AS SELECT * FROM upstream_bench_wide_source WHERE false;
SELECT max(snapshot_id) AS v0 FROM ducklake.ducklake_snapshot \gset
SELECT (SELECT count(*) FROM upstream_bench_wide) AS rows,
       count(*) AS columns,
       string_agg(c.column_type, ',' ORDER BY c.column_order) =
           (SELECT string_agg((ARRAY['int64', 'float64', 'varchar'])[j % 3 + 1], ',' ORDER BY j)
            FROM generate_series(0, 119) AS j) AS expected_types,
       (SELECT count(*) FROM ducklake.list_files('upstream_bench_wide'::regclass)) AS files
FROM ducklake.ducklake_column c JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_bench_wide' AND t.end_snapshot IS NULL AND c.end_snapshot IS NULL;
INSERT INTO upstream_bench_wide SELECT * FROM upstream_bench_wide_source WHERE c0 = 0;
INSERT INTO upstream_bench_wide SELECT * FROM upstream_bench_wide_source WHERE c0 = 1;
INSERT INTO upstream_bench_wide SELECT * FROM upstream_bench_wide_source WHERE c0 = 2;
INSERT INTO upstream_bench_wide SELECT * FROM upstream_bench_wide_source WHERE c0 = 3;
INSERT INTO upstream_bench_wide SELECT * FROM upstream_bench_wide_source WHERE c0 = 4;
INSERT INTO upstream_bench_wide SELECT * FROM upstream_bench_wide_source WHERE c0 = 5;
INSERT INTO upstream_bench_wide SELECT * FROM upstream_bench_wide_source WHERE c0 = 6;
INSERT INTO upstream_bench_wide SELECT * FROM upstream_bench_wide_source WHERE c0 = 7;
CREATE TEMP TABLE upstream_bench_wide_copy AS SELECT * FROM upstream_bench_wide;
SELECT (SELECT count(*) FROM upstream_bench_wide) AS rows,
       (SELECT count(*) FROM (SELECT * FROM upstream_bench_wide_copy EXCEPT ALL
                              SELECT * FROM upstream_bench_wide_source) AS d) AS differing_rows,
       (SELECT count(*) FROM ducklake.list_files('upstream_bench_wide'::regclass)) AS files,
       (SELECT max(snapshot_id) - :v0 FROM ducklake.ducklake_snapshot) AS insert_snapshots;
DROP TABLE upstream_bench_wide_copy;
DROP TABLE upstream_bench_wide_source;
DROP TABLE upstream_bench_wide;
