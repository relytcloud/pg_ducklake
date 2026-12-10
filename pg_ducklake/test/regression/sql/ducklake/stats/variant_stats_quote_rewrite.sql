-- Upstream: test/sql/stats/variant_stats_quote_rewrite.test
-- Variant extra_stats containing a quote are stored unescaped and survive a rewrite.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_variant_quote_rewrite (v ducklake.variant) USING ducklake;
CALL ducklake.set_option('rewrite_delete_threshold', 0, 'upstream_variant_quote_rewrite'::regclass);
INSERT INTO upstream_variant_quote_rewrite VALUES ('{"text": "it''s fine"}');
SELECT count(*) FILTER (WHERE s.extra_stats LIKE '%it''s fine%') AS unescaped,
       count(*) FILTER (WHERE s.extra_stats LIKE '%it''''s%') AS doubled
FROM ducklake.ducklake_file_column_stats s JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_variant_quote_rewrite' AND t.end_snapshot IS NULL;
INSERT INTO upstream_variant_quote_rewrite VALUES ('{"text": "a"}'), ('{"text": "b"}');
DELETE FROM upstream_variant_quote_rewrite WHERE v ->> 'text' = 'a';
SELECT * FROM ducklake.rewrite_data_files('upstream_variant_quote_rewrite'::regclass);
SELECT count(*) FROM upstream_variant_quote_rewrite WHERE v ->> 'text' = 'it''s fine';
SELECT count(*) FROM upstream_variant_quote_rewrite;
DROP TABLE upstream_variant_quote_rewrite;
