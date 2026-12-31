-- ALTER on a DuckLake table that bumps the per-table schema_version
-- (set_partition, ADD COLUMN, ...) must keep later inserts inlined: they go
-- to the inlined data table of the new schema_version (issue #197).

CALL ducklake.set_option('data_inlining_row_limit', 100);

-- ------------------------------------------------------------------
-- 1. set_partition -- DuckLake bumps per-table schema_version
-- ------------------------------------------------------------------
CREATE TABLE api_part (a INT, b INT) USING ducklake;
INSERT INTO api_part VALUES (1, 1), (2, 2);                  -- seeds inlined table

-- After seeding: api_part has 2 rows, single inlined heap table holds them.
SELECT a, b FROM api_part ORDER BY a;
SELECT count(*) AS idt_rows
FROM ducklake.ducklake_inlined_data_tables idt
JOIN ducklake.ducklake_table dt USING (table_id)
WHERE dt.table_name = 'api_part' AND dt.end_snapshot IS NULL;
SELECT idt.table_name AS seed_inlined
FROM ducklake.ducklake_inlined_data_tables idt
JOIN ducklake.ducklake_table dt USING (table_id)
WHERE dt.table_name = 'api_part' AND dt.end_snapshot IS NULL
\gset
SELECT _ducklake_row_id, a, b FROM ducklake.:"seed_inlined" ORDER BY _ducklake_row_id;

CALL ducklake.set_partition('api_part'::regclass, 'a');      -- bumps schema_version

INSERT INTO api_part VALUES (3, 3);
SELECT a, b FROM api_part ORDER BY a;

-- After ALTER + INSERT: two inlined heap tables exist; the new row
-- landed in the one DuckLake created at the bumped schema_version
-- while the seed rows stay in the old one.
SELECT count(*) AS idt_rows
FROM ducklake.ducklake_inlined_data_tables idt
JOIN ducklake.ducklake_table dt USING (table_id)
WHERE dt.table_name = 'api_part' AND dt.end_snapshot IS NULL;

SELECT idt.table_name AS old_inlined
FROM ducklake.ducklake_inlined_data_tables idt
JOIN ducklake.ducklake_table dt USING (table_id)
WHERE dt.table_name = 'api_part' AND dt.end_snapshot IS NULL
ORDER BY idt.schema_version ASC LIMIT 1
\gset
SELECT idt.table_name AS new_inlined
FROM ducklake.ducklake_inlined_data_tables idt
JOIN ducklake.ducklake_table dt USING (table_id)
WHERE dt.table_name = 'api_part' AND dt.end_snapshot IS NULL
ORDER BY idt.schema_version DESC LIMIT 1
\gset

-- Old (seed-sv) heap table: still holds the pre-ALTER rows, no new row here.
SELECT 'old' AS which, _ducklake_row_id, a, b FROM ducklake.:"old_inlined" ORDER BY _ducklake_row_id;
-- New (bumped-sv) heap table: receives the post-ALTER row only.
SELECT 'new' AS which, _ducklake_row_id, a, b FROM ducklake.:"new_inlined" ORDER BY _ducklake_row_id;

DROP TABLE api_part;

-- ------------------------------------------------------------------
-- 2. set_sort -- DuckLake does NOT bump per-table schema_version
-- ------------------------------------------------------------------
CREATE TABLE api_sort (a INT, b INT) USING ducklake;
INSERT INTO api_sort VALUES (1, 1), (2, 2);
CALL ducklake.set_sort('api_sort'::regclass, 'a ASC');

INSERT INTO api_sort VALUES (3, 3);
SELECT a, b FROM api_sort ORDER BY a;

DROP TABLE api_sort;

-- ------------------------------------------------------------------
-- 3. ADD COLUMN -- bumps schema_version (same trigger as case 1)
-- ------------------------------------------------------------------
CREATE TABLE api_add (a INT, b INT) USING ducklake;
INSERT INTO api_add VALUES (1, 1), (2, 2);
ALTER TABLE api_add ADD COLUMN c INT DEFAULT 0;

INSERT INTO api_add (a, b, c) VALUES (3, 3, 3);
SELECT a, b, c FROM api_add ORDER BY a;

DROP TABLE api_add;

-- ------------------------------------------------------------------
-- Cleanup
-- ------------------------------------------------------------------
CALL ducklake.set_option('data_inlining_row_limit', 0);
