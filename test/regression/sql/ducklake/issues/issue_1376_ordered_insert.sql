-- Upstream: test/sql/issues/issue_1376_ordered_insert.test
-- A sorted table writes files whose key ranges do not overlap.
CALL ducklake.set_option('data_inlining_row_limit', 0);
SELECT ducklake.raw_query($$ SET preserve_insertion_order = false $$);
CREATE TABLE upstream_issue_1376_sorted (k bigint) USING ducklake;
CALL ducklake.set_sort('upstream_issue_1376_sorted'::regclass, 'k ASC');
CALL ducklake.set_option('target_file_size', '200KB', 'upstream_issue_1376_sorted'::regclass);
INSERT INTO upstream_issue_1376_sorted SELECT (i::bigint * 7919) % 300000 FROM generate_series(0, 299999) AS g(i);
CREATE TEMP TABLE upstream_issue_1376_ranges AS
SELECT s.data_file_id AS f, s.min_value::bigint AS mn, s.max_value::bigint AS mx
FROM ducklake.ducklake_file_column_stats s
JOIN ducklake.ducklake_data_file d USING (data_file_id)
JOIN ducklake.ducklake_table t ON t.table_id = d.table_id
WHERE t.table_name = 'upstream_issue_1376_sorted';
SELECT count(*) > 1 AS several_files FROM upstream_issue_1376_ranges;
SELECT count(*) AS overlapping_files
FROM upstream_issue_1376_ranges a JOIN upstream_issue_1376_ranges b ON a.f < b.f AND a.mn <= b.mx AND b.mn <= a.mx;
SELECT count(*), count(DISTINCT k) FROM upstream_issue_1376_sorted;
-- A point probe reads the one file that can hold the key.
SELECT (SELECT count(*) FROM upstream_issue_1376_sorted WHERE k = 149999) AS matching_rows,
       (SELECT count(*) FROM upstream_issue_1376_ranges WHERE 149999 BETWEEN mn AND mx) AS candidate_files;
-- The rows inside the files are sorted as well.
SELECT count(*) AS unsorted_rows
FROM (SELECT k, lag(k) OVER (PARTITION BY ducklake.filename() ORDER BY ducklake.file_row_number()) AS prev
      FROM upstream_issue_1376_sorted) AS q
WHERE k < prev;
-- A table without a sort key keeps the parallel write.
CREATE TABLE upstream_issue_1376_unsorted USING ducklake AS
SELECT (i::bigint * 7919) % 300000 AS k FROM generate_series(0, 299999) AS g(i);
SELECT count(*) FROM upstream_issue_1376_unsorted;
SELECT ducklake.raw_query($$ RESET preserve_insertion_order $$);
DROP TABLE upstream_issue_1376_ranges;
DROP TABLE upstream_issue_1376_sorted;
DROP TABLE upstream_issue_1376_unsorted;
DELETE FROM ducklake.ducklake_metadata WHERE key = 'target_file_size' AND scope = 'table';
