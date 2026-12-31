-- COPY FROM into a DuckLake table is rejected before any data is read.
CREATE TABLE copy_target (id int NOT NULL, name text DEFAULT 'default name', val numeric(10, 2)) USING ducklake;
COPY (SELECT i, 'row ' || i, i * 1.5 FROM generate_series(1, 3) i) TO '/tmp/pg_ducklake_testdata/copy_from.csv'
    WITH (FORMAT csv);

-- No data lines follow: the statement fails before COPY enters streaming mode.
COPY copy_target FROM STDIN;
COPY copy_target (id, name) FROM STDIN WITH (FORMAT csv);
COPY copy_target FROM '/tmp/pg_ducklake_testdata/copy_from.csv' WITH (FORMAT csv);
COPY copy_target FROM PROGRAM 'cat /tmp/pg_ducklake_testdata/copy_from.csv' WITH (FORMAT csv);
BEGIN;
COPY copy_target FROM STDIN;
ROLLBACK;
BEGIN;
COPY copy_target FROM '/tmp/pg_ducklake_testdata/copy_from.csv' WITH (FORMAT csv);
ROLLBACK;
SELECT count(*) FROM copy_target;

-- The hinted workaround: COPY into a temporary table, then INSERT ... SELECT.
CREATE TEMP TABLE copy_stage (LIKE copy_target);
COPY copy_stage FROM STDIN;
10	alice	1.5
11	\N	2.75
\.
COPY copy_stage FROM '/tmp/pg_ducklake_testdata/copy_from.csv' WITH (FORMAT csv);
INSERT INTO copy_target SELECT * FROM copy_stage;
SELECT * FROM copy_target ORDER BY id;

-- A column list: the omitted column gets its default.
TRUNCATE copy_stage;
COPY copy_stage (id, val) FROM STDIN WITH (FORMAT csv);
20,20.25
\.
BEGIN;
INSERT INTO copy_target (id, val) SELECT id, val FROM copy_stage;
COMMIT;
SELECT * FROM copy_target WHERE id >= 20 ORDER BY id;

DROP TABLE copy_stage;

-- COPY TO still reads the table.
COPY copy_target (id, name) TO STDOUT WITH (FORMAT csv);

DROP TABLE copy_target;
