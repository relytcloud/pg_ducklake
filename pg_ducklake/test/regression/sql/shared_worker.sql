-- Queries and writes planned and run by the shared per-database duckdb worker.
CREATE TABLE sw_t (i int, d double precision, s text, b boolean, ts timestamp, dt date, n numeric(10, 2)) USING ducklake;
INSERT INTO sw_t
SELECT g, g * 1.5, 'row' || g, g % 2 = 0, '2024-01-01'::timestamp + g * interval '1 hour', ('2024-01-01'::date + g * interval '1 day')::date, g * 0.25
FROM generate_series(1, 1000) g;
INSERT INTO sw_t VALUES (NULL, NULL, NULL, NULL, NULL, NULL, NULL);
-- Small inserts stay inlined in PostgreSQL; the worker reads them through its RPC.
CREATE TABLE sw_small (i int, s text) USING ducklake;
INSERT INTO sw_small VALUES (1, 'a'), (2, 'b'), (3, 'c');
CREATE TABLE sw_heap (i int, label text);
INSERT INTO sw_heap VALUES (1, 'one'), (2, 'two');

CREATE FUNCTION sw_total() RETURNS bigint LANGUAGE sql
AS $$ SELECT coalesce(total_sessions, 0) FROM ducklake.worker_stats() $$;

-- A backend that only dispatches never creates a DuckDB instance of its own:
-- the worker plans, explains and runs its queries.
\c -
SET ducklake.use_shared_worker = on;
SELECT count(*), count(i), sum(i), min(s), max(ts), min(dt), sum(n), bool_and(b) FROM sw_t;
SELECT i, d, s, b, ts, dt, n FROM sw_t WHERE i IN (1, 2, 1000) OR i IS NULL ORDER BY i NULLS LAST;
SELECT b, count(*), sum(d) FROM sw_t GROUP BY b ORDER BY b NULLS LAST;
SELECT t.i, t.s, sm.s FROM sw_t t JOIN sw_small sm ON sm.i = t.i ORDER BY t.i;
SELECT * FROM sw_small ORDER BY i;
PREPARE sw_first(int) AS SELECT i, s FROM sw_t WHERE i < $1 ORDER BY i;
EXECUTE sw_first(3);
DEALLOCATE sw_first;
EXPLAIN (COSTS OFF) SELECT count(*) FROM sw_t;
BEGIN;
SELECT count(*) FROM sw_t;
COMMIT;
SELECT num_nulls(i, d) FROM sw_t;
SELECT worker_pid IS NOT NULL AS has_worker, active_sessions, backend_has_engine FROM ducklake.worker_stats();

-- Parity: the same queries in-process.
SET ducklake.use_shared_worker = off;
SELECT count(*), count(i), sum(i), min(s), max(ts), min(dt), sum(n), bool_and(b) FROM sw_t;
SELECT i, d, s, b, ts, dt, n FROM sw_t WHERE i IN (1, 2, 1000) OR i IS NULL ORDER BY i NULLS LAST;
SELECT b, count(*), sum(d) FROM sw_t GROUP BY b ORDER BY b NULLS LAST;
SELECT t.i, t.s, sm.s FROM sw_t t JOIN sw_small sm ON sm.i = t.i ORDER BY t.i;
SELECT * FROM sw_small ORDER BY i;
EXPLAIN (COSTS OFF) SELECT count(*) FROM sw_t;
SELECT num_nulls(i, d) FROM sw_t;
SELECT backend_has_engine FROM ducklake.worker_stats();
SET ducklake.use_shared_worker = on;

-- Dispatch gate: only statements over DuckLake tables alone leave this backend.
SELECT sw_total() AS before \gset
SELECT count(*) FROM sw_t;
SELECT sw_total() > :before AS dispatched;

SELECT sw_total() AS before \gset
SELECT t.i, h.label FROM sw_t t JOIN sw_heap h ON h.i = t.i ORDER BY t.i;
SELECT sw_total() > :before AS dispatched;

CREATE TEMP TABLE sw_tmp (i int);
INSERT INTO sw_tmp VALUES (3);
SELECT sw_total() AS before \gset
SELECT t.i FROM sw_t t JOIN sw_tmp x ON x.i = t.i;
SELECT sw_total() > :before AS dispatched;

-- A transaction block keeps dispatching after it writes, and reads its own writes.
BEGIN;
SELECT sw_total() AS before \gset
SELECT count(*) FROM sw_small;
SELECT sw_total() > :before AS dispatched;
INSERT INTO sw_small VALUES (99, 'pending');
SELECT sw_total() AS before \gset
SELECT count(*) FROM sw_small;
SELECT sw_total() > :before AS dispatched;
ROLLBACK;
SELECT count(*) FROM sw_small;

-- Writing PostgreSQL tables does not stop dispatch; the abort makes the worker
-- re-attach this backend's catalog.
BEGIN;
INSERT INTO sw_heap VALUES (99);
SELECT sw_total() AS before \gset
SELECT count(*) FROM sw_small;
SELECT sw_total() > :before AS dispatched;
ROLLBACK;
SELECT count(*) FROM sw_small;

SELECT sw_total() AS before \gset
INSERT INTO sw_small VALUES (4, 'd');
SELECT sw_total() > :before AS dispatched;

SELECT sw_total() AS before \gset
EXPLAIN (COSTS OFF) SELECT count(*) FROM sw_t;
SELECT sw_total() > :before AS dispatched;

-- Parameters travel with the query.
PREPARE sw_p(int, text) AS SELECT i, s FROM sw_t WHERE i > $1 AND s <> $2 ORDER BY i LIMIT 3;
SELECT sw_total() AS before \gset
EXECUTE sw_p(997, 'row999');
EXECUTE sw_p(997, NULL);
SELECT sw_total() > :before AS dispatched;

-- Dispatches nest: the loop's query holds a session while each inner query
-- opens another one on the same worker and arena.
SELECT sw_total() AS before \gset
DO $$
DECLARE
	r record;
	n bigint;
	total bigint := 0;
BEGIN
	FOR r IN SELECT i FROM sw_t WHERE i <= 3 ORDER BY i LOOP
		SELECT count(*) INTO n FROM sw_small WHERE i = r.i;
		total := total + n;
	END LOOP;
	RAISE NOTICE 'matched %', total;
END $$;
SELECT sw_total() > :before AS dispatched;

-- Session settings travel with the query (in-process DuckDB keeps the
-- TimeZone it was initialized with, so only the worker follows the SET).
SET TimeZone = 'Asia/Tokyo';
SELECT (ts::timestamptz)::text FROM sw_t WHERE i = 1;
SET ducklake.use_shared_worker = off;
SELECT (ts::timestamptz)::text FROM sw_t WHERE i = 1;
RESET TimeZone;

-- Errors keep their DuckDB type and message.
SELECT s::int FROM sw_t WHERE i = 1;
SET ducklake.use_shared_worker = on;
SELECT s::int FROM sw_t WHERE i = 1;

-- Cancellation reaches the worker; the worker survives it.
SET statement_timeout = '300ms';
SELECT count(*) FROM sw_t a, sw_t b, sw_t c, sw_t d WHERE (a.i + b.i + c.i + d.i) % 7 = 3;
RESET statement_timeout;
SELECT count(*) FROM sw_t;

-- A killed worker is respawned by the next dispatch.
SELECT pg_terminate_backend(worker_pid) FROM ducklake.worker_stats();
DO $$
BEGIN
	WHILE EXISTS (SELECT 1 FROM ducklake.worker_stats() WHERE worker_pid IS NOT NULL) LOOP
		PERFORM pg_sleep(0.05);
	END LOOP;
END $$;
SELECT count(*) FROM sw_t;
SELECT worker_pid IS NOT NULL AS has_worker FROM ducklake.worker_stats();

-- Result pages: regression.conf sets 64kB arena pages, so these rows span
-- several pages; a row larger than a page and a nested type travel serialized.
CREATE TABLE sw_wide (i int, s text, l int[]) USING ducklake;
INSERT INTO sw_wide SELECT g, repeat('x', 1000), ARRAY[g, g + 1] FROM generate_series(1, 500) g;
INSERT INTO sw_wide VALUES (0, repeat('y', 200000), ARRAY[0]);
SET ducklake.use_shared_worker = off;
SELECT count(*), sum(length(s)), min(i), max(i) FROM sw_wide;
SELECT i, length(s), left(s, 3) FROM sw_wide WHERE i IN (0, 1, 500) ORDER BY i;
SELECT i, l FROM sw_wide WHERE i <= 2 ORDER BY i;
SET ducklake.use_shared_worker = on;
SELECT count(*), sum(length(s)), min(i), max(i) FROM sw_wide;
SELECT i, length(s), left(s, 3) FROM sw_wide WHERE i IN (0, 1, 500) ORDER BY i;
SELECT i, l FROM sw_wide WHERE i <= 2 ORDER BY i;
SELECT count(*) FROM (SELECT s FROM sw_wide WHERE i > 0) x;

-- A cursor keeps its worker session open across the statements of its transaction.
BEGIN;
DECLARE sw_c CURSOR FOR SELECT i FROM sw_wide WHERE i <= 4 ORDER BY i;
FETCH 2 FROM sw_c;
SELECT count(*) FROM sw_small;
FETCH 2 FROM sw_c;
CLOSE sw_c;
COMMIT;

-- A cursor that stopped reading mid-result does not hold up other sessions,
-- and a subtransaction abort re-attaches the catalog underneath it.
BEGIN;
DECLARE sw_c CURSOR FOR SELECT i, s FROM sw_wide;
MOVE 2 FROM sw_c;
SAVEPOINT sp;
INSERT INTO sw_heap VALUES (99);
SELECT count(*) FROM sw_small;
ROLLBACK TO sp;
SELECT sw_total() AS before \gset
SELECT count(*) FROM sw_small;
SELECT sw_total() > :before AS dispatched;
MOVE ALL FROM sw_c;
COMMIT;

-- Inlined VARIANT rows are shipped by the backend and decoded in the worker.
CREATE TABLE sw_variant (id int, v ducklake.variant) USING ducklake;
INSERT INTO sw_variant VALUES (1, 'hello'), (2, '42'), (3, NULL);
SELECT id, v FROM sw_variant ORDER BY id;
SET ducklake.use_shared_worker = off;
SELECT id, v FROM sw_variant ORDER BY id;
DROP TABLE sw_variant;

-- Writes run in the worker too: a statement outside a transaction block
-- commits there with its statement, and the backend still has no DuckDB.
CREATE TABLE sw_w (i int, s text) USING ducklake;
\c -
SET ducklake.use_shared_worker = on;
INSERT INTO sw_w SELECT g, 'r' || g FROM generate_series(1, 5) g;
INSERT INTO sw_w VALUES (10, 'ten');
UPDATE sw_w SET s = 'upd' WHERE i <= 2;
\echo :ROW_COUNT
DELETE FROM sw_w WHERE i = 3;
MERGE INTO sw_w t USING sw_small sm ON t.i = sm.i
WHEN MATCHED THEN UPDATE SET s = sm.s
WHEN NOT MATCHED THEN INSERT VALUES (sm.i + 100, sm.s);
PREPARE sw_ins(int, text) AS INSERT INTO sw_w VALUES ($1, $2);
EXECUTE sw_ins(11, 'eleven');
EXECUTE sw_ins(12, NULL);
DEALLOCATE sw_ins;
SELECT * FROM sw_w ORDER BY i;

-- A transaction block's writes stay in one DuckDB transaction of the worker,
-- which commits or rolls back with the PostgreSQL transaction.
BEGIN;
INSERT INTO sw_w VALUES (20, 'twenty');
UPDATE sw_w SET s = 'x' WHERE i = 20;
INSERT INTO sw_heap VALUES (20, 'twenty');
SELECT i, s FROM sw_w WHERE i >= 12 ORDER BY i;
COMMIT;
SELECT i, s FROM sw_w WHERE i >= 12 ORDER BY i;
BEGIN;
DELETE FROM sw_w;
SELECT count(*) FROM sw_w;
ROLLBACK;
SELECT count(*) FROM sw_w;
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT count(*) FROM sw_w;
DELETE FROM sw_w WHERE i = 20;
SELECT count(*) FROM sw_w;
COMMIT;
SELECT count(*) FROM sw_w;
SELECT backend_has_engine FROM ducklake.worker_stats();
-- A failed statement aborts both transactions.
BEGIN;
INSERT INTO sw_w VALUES (30, 'thirty');
INSERT INTO sw_w SELECT 1 / (i - 1), 'zero' FROM sw_w WHERE i = 1;
ROLLBACK;
SELECT count(*) FROM sw_w WHERE i = 30;
-- Like in-process, no savepoints once DuckDB holds a transaction.
BEGIN;
INSERT INTO sw_w VALUES (31, 'x');
SAVEPOINT sp;
ROLLBACK;
BEGIN;
SAVEPOINT sp;
INSERT INTO sw_w VALUES (31, 'x');
ROLLBACK;
-- A transaction that wrote in the worker cannot move to this backend's DuckDB.
BEGIN;
INSERT INTO sw_w VALUES (32, 'x');
INSERT INTO sw_w SELECT i, label FROM sw_heap;
ROLLBACK;
BEGIN;
INSERT INTO sw_w VALUES (33, 'x');
ALTER TABLE sw_w ADD COLUMN extra int;
ROLLBACK;
-- The other way around works: the transaction stays in this backend.
BEGIN;
INSERT INTO sw_w SELECT i + 200, label FROM sw_heap WHERE i = 1;
INSERT INTO sw_w VALUES (34, 'x');
SELECT i, s FROM sw_w WHERE i IN (34, 201) ORDER BY i;
COMMIT;
SELECT i, s FROM sw_w WHERE i IN (34, 201) ORDER BY i;
-- Loops over a query of the writing transaction.
BEGIN;
INSERT INTO sw_w VALUES (40, 'forty');
DO $$
DECLARE
	r record;
BEGIN
	FOR r IN SELECT i FROM sw_w WHERE i >= 34 ORDER BY i LOOP
		UPDATE sw_w SET s = 'loop' WHERE i = r.i;
	END LOOP;
END $$;
SELECT i, s FROM sw_w WHERE i >= 34 ORDER BY i;
COMMIT;
SELECT i, s FROM sw_w WHERE i >= 34 ORDER BY i;
DROP TABLE sw_w;

RESET ducklake.use_shared_worker;
DROP FUNCTION sw_total();
DROP TABLE sw_t, sw_small, sw_heap, sw_wide;
