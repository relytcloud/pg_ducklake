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

-- Infinite dates and timestamps
CREATE TABLE prepare_infinity(id int, d date, ts timestamp, tstz timestamptz) USING ducklake;
INSERT INTO prepare_infinity VALUES
    (1, '-infinity', '-infinity', '-infinity'), (2, '2024-01-01', '2024-01-01', '2024-01-01'),
    (3, 'infinity', 'infinity', 'infinity');
PREPARE infinity_date(date) AS SELECT id FROM prepare_infinity WHERE d = $1 OR d > $1 ORDER BY id;
EXECUTE infinity_date('infinity');
EXECUTE infinity_date('-infinity');
PREPARE infinity_timestamp(timestamp) AS SELECT id FROM prepare_infinity WHERE ts <= $1 ORDER BY id;
EXECUTE infinity_timestamp('infinity');
EXECUTE infinity_timestamp('-infinity');
PREPARE infinity_timestamptz(timestamptz) AS SELECT id FROM prepare_infinity WHERE tstz <= $1 ORDER BY id;
EXECUTE infinity_timestamptz('infinity');
EXECUTE infinity_timestamptz('-infinity');
PREPARE infinity_constant(date, timestamp, timestamptz) AS
    SELECT id FROM prepare_infinity WHERE '2024-01-01'::date < $1 AND '2024-01-01'::timestamp < $2 AND
                                          '2024-01-01'::timestamptz < $3 ORDER BY id;
EXECUTE infinity_constant('infinity', 'infinity', 'infinity');
EXECUTE infinity_constant('infinity', 'infinity', '-infinity');
-- Timestamps that DuckDB doesn't support are rejected, like in a column
EXECUTE infinity_timestamp('294276-12-31');
DEALLOCATE ALL;

DROP TABLE prepare_t, prepare_infinity;
