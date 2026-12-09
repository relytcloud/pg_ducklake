-- Upstream: test/sql/sorted_table/data_inlining_flush_sorted_typed_order.test
-- Expression sort keys are set with DuckDB's ALTER TABLE: ducklake.set_sort only takes plain columns.
CALL ducklake.set_option('data_inlining_row_limit', 10);

-- lists are inlined as text, and col1 is also a flush scan alias
CREATE TABLE upstream_fsto_t (col0 integer, col1 integer[]) USING ducklake;
INSERT INTO upstream_fsto_t SELECT * FROM (VALUES (1, ARRAY[10]), (2, ARRAY[9])) AS v(a, b);
SELECT ducklake.raw_query($$ ALTER TABLE pgducklake.public.upstream_fsto_t SET SORTED BY (col1) $$);
DELETE FROM upstream_fsto_t WHERE col0 = 2;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_fsto_t'::regclass) AS r;
SELECT col0 FROM upstream_fsto_t ORDER BY col0;

-- sort expressions see the typed value
CREATE TABLE upstream_fsto_e (id integer, k integer[]) USING ducklake;
SELECT ducklake.raw_query($$ ALTER TABLE pgducklake.public.upstream_fsto_e SET SORTED BY ((k[1] + 0)) $$);
INSERT INTO upstream_fsto_e SELECT 1, ARRAY[9];
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_fsto_e'::regclass) AS r;
SELECT id FROM upstream_fsto_e ORDER BY id;

-- text is inlined as bytea
CREATE TABLE upstream_fsto_p (id integer, v text) USING ducklake;
CALL ducklake.set_partition('upstream_fsto_p'::regclass, 'v');
INSERT INTO upstream_fsto_p VALUES (1, U&'\00e9');
DELETE FROM upstream_fsto_p WHERE id = 1;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_fsto_p'::regclass) AS r;
SELECT id FROM upstream_fsto_p ORDER BY id;

-- the file follows the collation of the sort expression
CREATE TABLE upstream_fsto_c (id integer, k text) USING ducklake;
SELECT ducklake.raw_query($$ ALTER TABLE pgducklake.public.upstream_fsto_c SET SORTED BY ((k COLLATE nocase)) $$);
INSERT INTO upstream_fsto_c VALUES (1, 'B'), (2, 'a'), (3, 'C');
DELETE FROM upstream_fsto_c WHERE id = 1;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_fsto_c'::regclass) AS r;
SELECT id FROM upstream_fsto_c ORDER BY ducklake.file_row_number();

-- the sort column changes type after the rows were inlined
CREATE TABLE upstream_fsto_a (id integer, k integer) USING ducklake;
CALL ducklake.set_sort('upstream_fsto_a'::regclass, 'k');
INSERT INTO upstream_fsto_a VALUES (1, 9);
ALTER TABLE upstream_fsto_a ALTER k TYPE bigint;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_fsto_a'::regclass) AS r;
SELECT id FROM upstream_fsto_a ORDER BY id;

-- columns are dropped and added after the rows were inlined
CREATE TABLE upstream_fsto_n (a integer, id integer, k integer) USING ducklake;
INSERT INTO upstream_fsto_n VALUES (0, 1, 2), (0, 2, 1);
ALTER TABLE upstream_fsto_n DROP COLUMN a;
ALTER TABLE upstream_fsto_n ADD COLUMN c bigint;
CALL ducklake.set_sort('upstream_fsto_n'::regclass, 'k', 'c');
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_fsto_n'::regclass) AS r;
SELECT id FROM upstream_fsto_n ORDER BY ducklake.file_row_number();

-- a positional sort key names a table column
CREATE TABLE upstream_fsto_h (k integer, id integer, x integer, y integer) USING ducklake;
SELECT ducklake.raw_query($$ ALTER TABLE pgducklake.public.upstream_fsto_h SET SORTED BY ((#4 + 0)) $$);
INSERT INTO upstream_fsto_h VALUES (9, 1, 0, 2), (10, 2, 0, 1), (100, 3, 0, 0);
DELETE FROM upstream_fsto_h WHERE id = 1;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_fsto_h'::regclass) AS r;
SELECT id FROM upstream_fsto_h ORDER BY ducklake.file_row_number();

-- the flush ignores a volatile sort key
CREATE TABLE upstream_fsto_r (id integer) USING ducklake;
SELECT ducklake.raw_query($$ ALTER TABLE pgducklake.public.upstream_fsto_r SET SORTED BY (random()) $$);
INSERT INTO upstream_fsto_r SELECT i FROM generate_series(0, 9) AS g(i);
DELETE FROM upstream_fsto_r WHERE id % 2 = 1;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_fsto_r'::regclass) AS r;
SELECT id FROM upstream_fsto_r ORDER BY id;

-- the flush ignores a descending default order
SELECT ducklake.raw_query($$ SET default_order = 'DESC' $$);
CREATE TABLE upstream_fsto_o (id integer) USING ducklake;
CALL ducklake.set_sort('upstream_fsto_o'::regclass, 'id');
INSERT INTO upstream_fsto_o VALUES (0), (1);
DELETE FROM upstream_fsto_o WHERE id = 0;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_fsto_o'::regclass) AS r;
SELECT id FROM upstream_fsto_o ORDER BY id;
CREATE TABLE upstream_fsto_q (id integer) USING ducklake;
INSERT INTO upstream_fsto_q VALUES (0), (1);
DELETE FROM upstream_fsto_q WHERE id = 0;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_fsto_q'::regclass) AS r;
SELECT id FROM upstream_fsto_q ORDER BY id;
SELECT ducklake.raw_query($$ RESET default_order $$);

DROP TABLE upstream_fsto_t, upstream_fsto_e, upstream_fsto_p, upstream_fsto_c, upstream_fsto_a,
           upstream_fsto_n, upstream_fsto_h, upstream_fsto_r, upstream_fsto_o, upstream_fsto_q;
CALL ducklake.set_option('data_inlining_row_limit', 0);
