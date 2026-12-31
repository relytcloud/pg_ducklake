-- CREATE TABLE without USING under default_table_access_method = ducklake, as pg_dump writes it.
CALL ducklake.set_option('data_inlining_row_limit', 0);
SET default_table_access_method = ducklake;

CREATE TABLE dam_plain (id int, val text);
INSERT INTO dam_plain VALUES (1, 'a'), (2, 'b');
SELECT * FROM dam_plain ORDER BY id;

-- ducklake.* options
CREATE TABLE dam_path (id int) WITH (ducklake.table_path = '/tmp/dam_path/');
INSERT INTO dam_path VALUES (1);
SELECT * FROM ducklake.query($$
  SELECT bool_and(starts_with(data_file, '/tmp/dam_path/')) AS path_ok
  FROM ducklake_list_files('pgducklake', 'dam_path', schema => 'public')
$$);
CREATE TABLE dam_bad (id int) WITH (ducklake.bogus = 'x');

-- CREATE TABLE AS, with and without options
CREATE TABLE dam_ctas AS SELECT i AS id FROM generate_series(1, 3) t(i);
SELECT count(*) FROM dam_ctas;
CREATE TABLE dam_ctas_path WITH (ducklake.table_path = '/tmp/dam_ctas_path/') AS SELECT 1 AS id;
SELECT * FROM ducklake.query($$
  SELECT bool_and(starts_with(data_file, '/tmp/dam_ctas_path/')) AS path_ok
  FROM ducklake_list_files('pgducklake', 'dam_ctas_path', schema => 'public')
$$);

CREATE TABLE dam_like (LIKE dam_plain);
INSERT INTO dam_like SELECT * FROM dam_plain;
SELECT count(*) FROM dam_like;

-- An explicit USING wins, and heap tables do not take ducklake.* options.
CREATE TABLE dam_heap (id int) USING heap;
CREATE TABLE dam_heap_opt (id int) USING heap WITH (ducklake.table_path = '/tmp/dam_heap_opt/');

-- A partitioned table has no access method, so it takes no ducklake.* options; its partitions would be
-- DuckLake tables, which cannot be partitions.
CREATE TABLE dam_parted (id int) PARTITION BY RANGE (id) WITH (ducklake.table_path = '/tmp/dam_parted/');
CREATE TABLE dam_parted (id int) PARTITION BY RANGE (id);
CREATE TABLE dam_parted_1 PARTITION OF dam_parted FOR VALUES FROM (0) TO (10);
CREATE TABLE dam_parted_2 PARTITION OF dam_parted FOR VALUES FROM (10) TO (20) USING heap;

CREATE TEMP TABLE dam_temp (id int);

SELECT c.relname, c.relkind, a.amname
FROM pg_class c LEFT JOIN pg_am a ON a.oid = c.relam
WHERE c.relname LIKE 'dam\_%' ORDER BY 1;
SELECT table_name FROM ducklake.ducklake_table WHERE table_name LIKE 'dam\_%' AND end_snapshot IS NULL ORDER BY 1;

-- A table_path does not reach the tables created after it.
SELECT * FROM ducklake.query($$
  SELECT bool_and(NOT starts_with(data_file, '/tmp/')) AS default_path
  FROM ducklake_list_files('pgducklake', 'dam_like', schema => 'public')
$$);

-- The extension can be created again while the setting still names its access method.
SET client_min_messages = warning;
DROP TABLE dam_parted, dam_heap;
DROP EXTENSION pg_ducklake CASCADE;
CREATE EXTENSION pg_ducklake;
RESET client_min_messages;
CREATE TABLE dam_again (id int);
INSERT INTO dam_again VALUES (1);
SELECT * FROM dam_again;
DROP TABLE dam_again;
RESET default_table_access_method;
