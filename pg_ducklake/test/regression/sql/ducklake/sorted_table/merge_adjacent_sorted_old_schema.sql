-- Upstream: test/sql/sorted_table/merge_adjacent_sorted_old_schema.test
-- Expression sort keys are set with DuckDB's ALTER TABLE: ducklake.set_sort only takes plain columns.
-- The two STRUCT-field cases are omitted: STRUCT columns have no PostgreSQL DDL spelling.
CALL ducklake.set_option('data_inlining_row_limit', 0);

-- the added sort column has another type than the dropped column in its position
CREATE TABLE upstream_mso_t (id bigint, d double precision, x2 bigint) USING ducklake;
INSERT INTO upstream_mso_t VALUES (1, 1.5, 10), (2, 2.5, 20), (3, 3.5, 30);
INSERT INTO upstream_mso_t VALUES (4, 4.5, 40), (5, 5.5, 50);
UPDATE upstream_mso_t SET d = d + 1 WHERE id >= 4;
ALTER TABLE upstream_mso_t DROP COLUMN x2;
ALTER TABLE upstream_mso_t ADD COLUMN x3 double precision;
CALL ducklake.set_sort('upstream_mso_t'::regclass, 'x3 DESC');
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.merge_adjacent_files('upstream_mso_t'::regclass) AS r;
SELECT * FROM upstream_mso_t ORDER BY id;

-- the added sort column has the type of the dropped column in its position
CREATE TABLE upstream_mso_b (id bigint, x2 bigint) USING ducklake;
INSERT INTO upstream_mso_b VALUES (1, 30), (2, 10);
INSERT INTO upstream_mso_b VALUES (3, 20);
ALTER TABLE upstream_mso_b DROP COLUMN x2;
ALTER TABLE upstream_mso_b ADD COLUMN x3 bigint;
CALL ducklake.set_sort('upstream_mso_b'::regclass, 'x3', 'id');
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.merge_adjacent_files('upstream_mso_b'::regclass) AS r;
SELECT id FROM upstream_mso_b ORDER BY ducklake.file_row_number();

-- a dropped column moves the sort column to another position
CREATE TABLE upstream_mso_q (a bigint, id bigint, v bigint) USING ducklake;
INSERT INTO upstream_mso_q VALUES (0, 1, 30), (0, 2, 10);
INSERT INTO upstream_mso_q VALUES (0, 3, 20);
ALTER TABLE upstream_mso_q DROP COLUMN a;
CALL ducklake.set_sort('upstream_mso_q'::regclass, 'v');
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.merge_adjacent_files('upstream_mso_q'::regclass) AS r;
SELECT id FROM upstream_mso_q ORDER BY ducklake.file_row_number();

-- the sort column was promoted to a wider type, the key overflows in the old type
CREATE TABLE upstream_mso_p (id bigint, v integer) USING ducklake;
INSERT INTO upstream_mso_p VALUES (1, 1500000000), (2, 10);
INSERT INTO upstream_mso_p VALUES (3, 20);
ALTER TABLE upstream_mso_p ALTER COLUMN v TYPE bigint;
SELECT ducklake.raw_query($$ ALTER TABLE pgducklake.public.upstream_mso_p SET SORTED BY (v * 2) $$);
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.merge_adjacent_files('upstream_mso_p'::regclass) AS r;
SELECT id, v FROM upstream_mso_p ORDER BY ducklake.file_row_number();

-- a renamed column keeps the name the sort key infers from it
CREATE TABLE upstream_mso_k (id bigint, old_v bigint) USING ducklake;
INSERT INTO upstream_mso_k VALUES (1, 30), (2, 10);
INSERT INTO upstream_mso_k VALUES (3, 20);
ALTER TABLE upstream_mso_k RENAME COLUMN old_v TO v;
SELECT ducklake.raw_query($$ ALTER TABLE pgducklake.public.upstream_mso_k SET SORTED BY (struct_extract(struct_pack(v), 'v')) $$);
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.merge_adjacent_files('upstream_mso_k'::regclass) AS r;
SELECT id FROM upstream_mso_k ORDER BY ducklake.file_row_number();

-- a column takes the name of a dropped column
CREATE TABLE upstream_mso_w (a bigint, b bigint, id bigint) USING ducklake;
INSERT INTO upstream_mso_w VALUES (5, 30, 1), (6, 10, 2);
INSERT INTO upstream_mso_w VALUES (7, 20, 3);
ALTER TABLE upstream_mso_w DROP COLUMN a;
ALTER TABLE upstream_mso_w RENAME COLUMN b TO a;
CALL ducklake.set_sort('upstream_mso_w'::regclass, 'a');
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.merge_adjacent_files('upstream_mso_w'::regclass) AS r;
SELECT id FROM upstream_mso_w ORDER BY ducklake.file_row_number();

-- a lambda parameter named like a promoted column is not a column
CREATE TABLE upstream_mso_l (id bigint, v integer) USING ducklake;
INSERT INTO upstream_mso_l VALUES (1, 30), (2, 10);
INSERT INTO upstream_mso_l VALUES (3, 20);
ALTER TABLE upstream_mso_l ALTER COLUMN v TYPE bigint;
SELECT ducklake.raw_query($$ ALTER TABLE pgducklake.public.upstream_mso_l SET SORTED BY (list_transform([v], lambda v: v + 0)[1]) $$);
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.merge_adjacent_files('upstream_mso_l'::regclass) AS r;
SELECT id FROM upstream_mso_l ORDER BY ducklake.file_row_number();

-- a positional reference inside a lambda refers to a promoted column
CREATE TABLE upstream_mso_pl (id bigint, v integer) USING ducklake;
INSERT INTO upstream_mso_pl VALUES (1, 30), (2, 10);
INSERT INTO upstream_mso_pl VALUES (3, 20);
ALTER TABLE upstream_mso_pl ALTER COLUMN v TYPE bigint;
SELECT ducklake.raw_query($$ ALTER TABLE pgducklake.public.upstream_mso_pl SET SORTED BY (list_transform([0], lambda v: #2)[1]) $$);
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.merge_adjacent_files('upstream_mso_pl'::regclass) AS r;
SELECT id FROM upstream_mso_pl ORDER BY ducklake.file_row_number();

-- a method call on a promoted column
CREATE TABLE upstream_mso_mc (id bigint, v integer) USING ducklake;
INSERT INTO upstream_mso_mc VALUES (1, 1500000000), (2, 10);
INSERT INTO upstream_mso_mc VALUES (3, 20);
ALTER TABLE upstream_mso_mc ALTER COLUMN v TYPE bigint;
SELECT ducklake.raw_query($$ ALTER TABLE pgducklake.public.upstream_mso_mc SET SORTED BY (v.multiply(2)) $$);
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.merge_adjacent_files('upstream_mso_mc'::regclass) AS r;
SELECT id FROM upstream_mso_mc ORDER BY ducklake.file_row_number();

-- a subquery in the sort key is rejected when the files are merged
CREATE TABLE upstream_mso_sq (id bigint, v bigint, other bigint) USING ducklake;
INSERT INTO upstream_mso_sq VALUES (1, 30, 0), (2, 10, 0);
INSERT INTO upstream_mso_sq VALUES (3, 20, 0);
ALTER TABLE upstream_mso_sq RENAME COLUMN other TO other2;
SELECT ducklake.raw_query($$ ALTER TABLE pgducklake.public.upstream_mso_sq SET SORTED BY ((SELECT v)) $$);
\set VERBOSITY sqlstate
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.merge_adjacent_files('upstream_mso_sq'::regclass) AS r;
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%subqueries are not allowed in ORDER_BY%' AS subquery_rejected;
SELECT count(*), (SELECT count(*) FROM ducklake.list_files('upstream_mso_sq'::regclass)) AS data_files FROM upstream_mso_sq;

-- subqueries next to a promoted column are rejected too
CREATE TABLE upstream_mso_nq (id bigint, v integer) USING ducklake;
INSERT INTO upstream_mso_nq VALUES (1, 30), (2, 10);
INSERT INTO upstream_mso_nq VALUES (3, 20);
ALTER TABLE upstream_mso_nq ALTER COLUMN v TYPE bigint;
SELECT ducklake.raw_query($$ ALTER TABLE pgducklake.public.upstream_mso_nq SET SORTED BY (((SELECT v) = ANY (SELECT 10)), id) $$);
\set VERBOSITY sqlstate
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.merge_adjacent_files('upstream_mso_nq'::regclass) AS r;
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%subqueries are not allowed in ORDER_BY%' AS subquery_rejected;
SELECT count(*), (SELECT count(*) FROM ducklake.list_files('upstream_mso_nq'::regclass)) AS data_files FROM upstream_mso_nq;

CREATE TABLE upstream_mso_uq (a bigint, id bigint, v bigint) USING ducklake;
INSERT INTO upstream_mso_uq VALUES (0, 1, 30), (0, 2, 10);
INSERT INTO upstream_mso_uq VALUES (0, 3, 20);
ALTER TABLE upstream_mso_uq DROP COLUMN a;
SELECT ducklake.raw_query($$ ALTER TABLE pgducklake.public.upstream_mso_uq SET SORTED BY (v + (SELECT 0)) $$);
\set VERBOSITY sqlstate
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.merge_adjacent_files('upstream_mso_uq'::regclass) AS r;
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%subqueries are not allowed in ORDER_BY%' AS subquery_rejected;
SELECT count(*), (SELECT count(*) FROM ducklake.list_files('upstream_mso_uq'::regclass)) AS data_files FROM upstream_mso_uq;

-- a positional sort key refers to the column at its position in the latest table
CREATE TABLE upstream_mso_r (a bigint, id bigint, v bigint) USING ducklake;
INSERT INTO upstream_mso_r VALUES (0, 1, 30), (0, 2, 10);
INSERT INTO upstream_mso_r VALUES (0, 3, 20);
SELECT ducklake.raw_query($$ ALTER TABLE pgducklake.public.upstream_mso_r SET SORTED BY (#2) $$);
ALTER TABLE upstream_mso_r DROP COLUMN a;
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.merge_adjacent_files('upstream_mso_r'::regclass) AS r;
SELECT id FROM upstream_mso_r ORDER BY ducklake.file_row_number();

-- a positional sort key whose column was dropped reports the error of the latest table
CREATE TABLE upstream_mso_o (id bigint, v bigint) USING ducklake;
INSERT INTO upstream_mso_o VALUES (1, 30), (2, 10);
INSERT INTO upstream_mso_o VALUES (3, 20);
SELECT ducklake.raw_query($$ ALTER TABLE pgducklake.public.upstream_mso_o SET SORTED BY (#2) $$);
ALTER TABLE upstream_mso_o DROP COLUMN v;
\set VERBOSITY sqlstate
SELECT r['files_processed']::bigint AS files_processed, r['files_created']::bigint AS files_created
FROM ducklake.merge_adjacent_files('upstream_mso_o'::regclass) AS r;
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%Positional reference 2 out of range%' AS positional_rejected;

DROP TABLE upstream_mso_t, upstream_mso_b, upstream_mso_q, upstream_mso_p, upstream_mso_k, upstream_mso_w,
           upstream_mso_l, upstream_mso_pl, upstream_mso_mc, upstream_mso_sq, upstream_mso_nq, upstream_mso_uq,
           upstream_mso_r, upstream_mso_o;
