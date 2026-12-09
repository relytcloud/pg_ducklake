-- Upstream: test/sql/stats/variant_null_counts.test
-- Skip: the catalog written by DuckDB 1.5.6 needs a second lake attached read-only, so the legacy cases are omitted.
-- NULL tests on variant columns, whose file statistics do not count NULL values.
\set VERBOSITY terse
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_variant_nulls (id integer, v ducklake.variant) USING ducklake;
INSERT INTO upstream_variant_nulls VALUES (1, '1'), (2, NULL), (3, 'abc');
SELECT (SELECT count(*) FROM upstream_variant_nulls WHERE v IS NULL) AS nulls,
       (SELECT count(*) FROM upstream_variant_nulls WHERE v IS NOT NULL) AS not_nulls;
-- The counts are unknown rather than zero.
SELECT s.value_count IS NULL AS no_value_count, s.null_count IS NULL AS no_null_count
FROM ducklake.ducklake_file_column_stats s
JOIN ducklake.ducklake_column c USING (table_id, column_id)
JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_variant_nulls' AND t.end_snapshot IS NULL AND c.column_name = 'v';
ALTER TABLE upstream_variant_nulls ALTER v SET NOT NULL;
-- Only NULL values.
CREATE TABLE upstream_variant_nulls_n (v ducklake.variant) USING ducklake;
INSERT INTO upstream_variant_nulls_n VALUES (NULL), (NULL);
SELECT (SELECT count(*) FROM upstream_variant_nulls_n WHERE v IS NULL) AS nulls,
       (SELECT count(*) FROM upstream_variant_nulls_n WHERE v IS NOT NULL) AS not_nulls;
-- Rows written in the same transaction.
BEGIN;
INSERT INTO upstream_variant_nulls_n VALUES (NULL), ('2');
SELECT (SELECT count(*) FROM upstream_variant_nulls_n WHERE v IS NULL) AS nulls,
       (SELECT count(*) FROM upstream_variant_nulls_n WHERE v IS NOT NULL) AS not_nulls;
COMMIT;
-- A table with data inlining enabled, flushed.
CREATE TABLE upstream_variant_nulls_f (id integer, v ducklake.variant) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_variant_nulls_f'::regclass);
INSERT INTO upstream_variant_nulls_f VALUES (1, '1'), (2, NULL);
SELECT count(*) >= 0 AS flush_ran FROM ducklake.flush_inlined_data('upstream_variant_nulls_f'::regclass);
SELECT (SELECT count(*) FROM upstream_variant_nulls_f WHERE v IS NULL) AS nulls,
       (SELECT count(*) FROM upstream_variant_nulls_f WHERE v IS NOT NULL) AS not_nulls;
DROP TABLE upstream_variant_nulls;
DROP TABLE upstream_variant_nulls_n;
DROP TABLE upstream_variant_nulls_f;
