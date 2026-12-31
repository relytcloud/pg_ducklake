-- Upstream: test/sql/alter/rename_table_existing_name.test
-- Renaming a table to the name of another table is rejected and leaves both tables.
CREATE TABLE upstream_rten_a (i integer) USING ducklake;
CREATE TABLE upstream_rten_b (i integer) USING ducklake;
ALTER TABLE upstream_rten_b RENAME TO upstream_rten_a;
SELECT table_name FROM ducklake.ducklake_table
WHERE table_name LIKE 'upstream_rten%' AND end_snapshot IS NULL ORDER BY table_name;
-- a quote in the name
CREATE TABLE "upstream_rten_quoted""name" (i integer) USING ducklake;
ALTER TABLE "upstream_rten_quoted""name" RENAME TO upstream_rten_a;
SELECT table_name FROM ducklake.ducklake_table
WHERE table_name LIKE 'upstream_rten%' AND end_snapshot IS NULL ORDER BY table_name;
DROP TABLE upstream_rten_a, upstream_rten_b, "upstream_rten_quoted""name";
