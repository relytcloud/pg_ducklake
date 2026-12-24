CREATE TABLE tx_commit_t (id int, v text) USING ducklake;

BEGIN;
INSERT INTO tx_commit_t VALUES (1, 'a');
INSERT INTO tx_commit_t VALUES (2, 'b');
COMMIT;

SELECT * FROM tx_commit_t ORDER BY id;

DROP TABLE tx_commit_t;

-- A rollback of the session's first DuckLake transaction leaves the session usable
CREATE TABLE tx_first_t (id int) USING ducklake;
INSERT INTO tx_first_t VALUES (1);

\c
BEGIN;
SELECT count(*) FROM tx_first_t;
ROLLBACK;
SELECT count(*) FROM tx_first_t;

\c
BEGIN;
INSERT INTO tx_first_t VALUES (2);
ROLLBACK;
SELECT count(*) FROM tx_first_t;

-- COMMIT inside a savepoint when the transaction did not use DuckDB
CREATE TABLE tx_heap (id int);
BEGIN;
SAVEPOINT s;
INSERT INTO tx_heap VALUES (1);
COMMIT;
SELECT count(*) FROM tx_heap;
DROP TABLE tx_heap;

DROP TABLE tx_first_t;
