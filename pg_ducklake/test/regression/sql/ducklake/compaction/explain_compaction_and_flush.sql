-- Upstream: test/sql/compaction/explain_compaction_and_flush.test
-- EXPLAIN shows the compaction and flush operators without running them.
-- Skip: EXPLAIN (SQL) reconstruction and the explain_output setting are DuckDB-only.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_ecaf_files (i integer) USING ducklake;
INSERT INTO upstream_ecaf_files VALUES (1);
INSERT INTO upstream_ecaf_files VALUES (2);
CREATE TABLE upstream_ecaf_inlined (i integer) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_ecaf_inlined'::regclass);
INSERT INTO upstream_ecaf_inlined VALUES (3);
CREATE FUNCTION upstream_ecaf_plan_has(query text, operator text) RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE
    line text;
    found boolean := false;
BEGIN
    FOR line IN EXECUTE 'EXPLAIN ' || query LOOP
        found := found OR upper(line) LIKE '%' || operator || '%';
    END LOOP;
    RETURN found;
END $$;
SELECT upstream_ecaf_plan_has($$SELECT * FROM ducklake.merge_adjacent_files('upstream_ecaf_files'::regclass)$$, 'COMPACTION');
SELECT upstream_ecaf_plan_has($$SELECT * FROM ducklake.flush_inlined_data('upstream_ecaf_inlined'::regclass)$$, 'FLUSH');
-- explaining did not compact or flush anything
SELECT count(*) FROM ducklake.list_files('upstream_ecaf_files'::regclass);
SELECT count(*) FROM ducklake.list_files('upstream_ecaf_inlined'::regclass);
SELECT * FROM ducklake.merge_adjacent_files('upstream_ecaf_files'::regclass);
SELECT * FROM ducklake.flush_inlined_data('upstream_ecaf_inlined'::regclass);
SELECT i FROM upstream_ecaf_files UNION ALL SELECT i FROM upstream_ecaf_inlined ORDER BY i;
DROP FUNCTION upstream_ecaf_plan_has(text, text);
DROP TABLE upstream_ecaf_files, upstream_ecaf_inlined;
