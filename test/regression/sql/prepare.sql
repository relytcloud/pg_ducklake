CREATE TABLE prepare_t (id int, v text) USING ducklake;
INSERT INTO prepare_t VALUES (1, 'a'), (2, 'b');

-- Prepared statements cannot return columns whose type is only known when DuckDB executes the query
PREPARE duckdb_columns AS SELECT r['id'], r['v'] FROM ducklake.query('SELECT 1 AS id, 2 AS v') r;
PREPARE duckdb_star AS SELECT * FROM ducklake.query('SELECT 1 AS id, 2 AS v');
-- The prepared statements were not kept
EXECUTE duckdb_columns;
SELECT name FROM pg_prepared_statements;
-- Casting the columns works
PREPARE duckdb_cast AS SELECT r['id']::int AS id, r['v']::int AS v FROM ducklake.query('SELECT 1 AS id, 2 AS v') r;
EXECUTE duckdb_cast;
PREPARE table_columns AS SELECT * FROM prepare_t ORDER BY id;
EXECUTE table_columns;
DEALLOCATE ALL;

DROP TABLE prepare_t;
