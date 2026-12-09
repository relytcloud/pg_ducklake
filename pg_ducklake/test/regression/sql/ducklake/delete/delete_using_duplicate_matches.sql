-- Upstream: test/sql/delete/delete_using_duplicate_matches.test
-- DELETE USING counts a row that matches several rows of the USING side once.
CALL ducklake.set_option('data_inlining_row_limit', 1000);
CREATE TABLE upstream_delete_using_t USING ducklake AS
SELECT i FROM generate_series(0, 1999) AS g(i);
INSERT INTO upstream_delete_using_t SELECT i FROM generate_series(2000, 2099) AS g(i);
CREATE TABLE upstream_delete_using_d USING ducklake AS
SELECT i % 5 AS i FROM generate_series(0, 49) AS g(i)
UNION ALL SELECT 2000 + i % 5 FROM generate_series(0, 49) AS g(i);
\set QUIET off
-- Five rows of a data file and five inlined rows, each matched ten times.
DELETE FROM upstream_delete_using_t t USING upstream_delete_using_d d WHERE t.i = d.i;
SELECT count(*), sum(i) FROM upstream_delete_using_t;
-- Inlined rows and a data file of the current transaction.
BEGIN;
INSERT INTO upstream_delete_using_t SELECT 3000 + i FROM generate_series(0, 4) AS g(i);
INSERT INTO upstream_delete_using_t SELECT 4000 + i FROM generate_series(0, 1999) AS g(i);
DELETE FROM upstream_delete_using_t t
USING (SELECT 3000 + i % 5 AS i FROM generate_series(0, 49) AS g(i)
       UNION ALL SELECT 4000 + i % 3 FROM generate_series(0, 29) AS g(i)) d
WHERE t.i = d.i;
COMMIT;
SELECT count(*), sum(i) FROM upstream_delete_using_t WHERE i >= 3000;
\set QUIET on
DROP TABLE upstream_delete_using_t;
DROP TABLE upstream_delete_using_d;
CALL ducklake.set_option('data_inlining_row_limit', 0);
