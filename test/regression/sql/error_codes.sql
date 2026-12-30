-- SQLSTATEs of errors that come from DuckDB and from the shared worker, one
-- representative per class (see "Error codes" in docs/shared_worker.md).

CREATE TABLE ec_lake (i int, s text) USING ducklake;
CALL ducklake.set_option('data_inlining_row_limit', 0, 'ec_lake'::regclass);
INSERT INTO ec_lake SELECT g, 'x' FROM generate_series(1, 1000) g;
CREATE TABLE ec_heap (i int);

\set VERBOSITY sqlstate

-- Class 42: syntax and names.
SELECT ducklake.raw_query('SELEC 1');
SELECT ducklake.raw_query('SELECT * FROM ec_no_such_table');
SELECT ducklake.raw_query('SELECT ec_no_such_column FROM (SELECT 1 AS a)');
SELECT ducklake.raw_query('SELECT ec_no_such_function(1)');
SELECT ducklake.raw_query('CREATE TEMP TABLE ec_twice (i INT); CREATE TEMP TABLE ec_twice (i INT)');
SELECT ducklake.raw_query('DROP TABLE ec_twice');

-- Class 22: values.
SELECT ducklake.raw_query($$SELECT 'abc'::INT$$);
SELECT ducklake.raw_query('SELECT 2147483647::INT + 1::INT');
SELECT ducklake.raw_query('SELECT list_slice([1, 2, 3], 1, 2, 0)');

-- Class 23: constraints.
SELECT ducklake.raw_query('CREATE TEMP TABLE ec_not_null (i INT NOT NULL); INSERT INTO ec_not_null VALUES (NULL)');
SELECT ducklake.raw_query('DROP TABLE ec_not_null');

-- 58030: files.
SELECT ducklake.raw_query($$SELECT * FROM read_parquet('/ec_no_such_directory/f.parquet')$$);

-- 0A000: what the worker does not run.
WITH moved AS (DELETE FROM ec_heap RETURNING i) SELECT count(*) FROM ec_lake, moved;
SELECT ducklake.raw_query('SET threads = 2');
BEGIN;
INSERT INTO ec_lake VALUES (0, 'savepoint');
SAVEPOINT ec_savepoint;
ROLLBACK;

-- 57014: a cancel, also of a statement the worker computes.
SET statement_timeout = '200ms';
SELECT count(*) FROM ec_lake a, ec_lake b, ec_lake c WHERE (a.i + b.i + c.i) % 7 = 3;
RESET statement_timeout;

-- 40001: the worker exited with the transaction; 57P01: while a statement ran.
CREATE PROCEDURE ec_terminate_worker() LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_terminate_backend(worker_pid) FROM ducklake.worker_stats();
    WHILE EXISTS (SELECT 1 FROM ducklake.worker_stats() WHERE worker_pid IS NOT NULL) LOOP
        PERFORM pg_sleep(0.01);
    END LOOP;
END $$;
BEGIN;
INSERT INTO ec_lake VALUES (0, 'lost');
CALL ec_terminate_worker();
SELECT count(*) FROM ec_lake;
ROLLBACK;
BEGIN;
INSERT INTO ec_lake VALUES (0, 'lost');
CALL ec_terminate_worker();
COMMIT;
ROLLBACK;
BEGIN;
DECLARE ec_cursor CURSOR FOR SELECT a.i, a.s FROM ec_lake a, ec_lake b;
FETCH 1 FROM ec_cursor;
CALL ec_terminate_worker();
MOVE 900000 FROM ec_cursor;
ROLLBACK;

\set VERBOSITY default
SELECT count(*) FROM ec_lake;

DROP PROCEDURE ec_terminate_worker();
DROP TABLE ec_lake, ec_heap;
