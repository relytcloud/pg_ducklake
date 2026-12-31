-- Postgres divides two integers with an integer division that truncates
-- towards zero. DuckDB only does that with its // operator, its / operator
-- always does a floating point division.
CREATE TABLE integer_division_pg (id int, a int, b int, s smallint, l bigint, n numeric(10, 2), f float8);
INSERT INTO integer_division_pg VALUES
    (1, 7, 2, 7, 7, 7, 7),
    (2, -7, 2, -7, -7, -7, -7),
    (3, 7, -2, 7, 7, 7, 7),
    (4, 1, 3, 1, 1, 1, 1),
    (5, NULL, 2, NULL, NULL, NULL, NULL);
CREATE TABLE integer_division USING ducklake AS SELECT * FROM integer_division_pg;

-- Compare the Postgres result with the DuckDB result for the same query.
SELECT id, a / b AS int_int, s / b AS small_int, l / b AS big_int, b / l AS int_big, s / s AS small_small, a / 2 AS int_const
FROM integer_division_pg ORDER BY id;
SELECT id, a / b AS int_int, s / b AS small_int, l / b AS big_int, b / l AS int_big, s / s AS small_small, a / 2 AS int_const
FROM integer_division ORDER BY id;

-- The result has the same type as in Postgres
CREATE TABLE integer_division_types USING ducklake AS
SELECT a / b AS int_int, s / b AS small_int, l / b AS big_int, b / l AS int_big, s / s AS small_small
FROM integer_division;
SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute
WHERE attrelid = 'integer_division_types'::regclass AND attnum > 0 ORDER BY attnum;
DROP TABLE integer_division_types;

-- Operator precedence, nested divisions, and divisions of aggregates
SELECT id, 1 + a / b * 3 AS precedence, a / b / 2 AS nested, a / (b / 2) AS nested_right, a % b AS modulo
FROM integer_division_pg ORDER BY id;
SELECT sum(a) / count(*) AS sum_count, count(*) / 2 AS count_const, max(a) / min(b) AS max_min FROM integer_division_pg;
SELECT id, 1 + a / b * 3 AS precedence, a / b / 2 AS nested, a / (b / 2) AS nested_right, a % b AS modulo
FROM integer_division ORDER BY id;
SELECT sum(a) / count(*) AS sum_count, count(*) / 2 AS count_const, max(a) / min(b) AS max_min FROM integer_division;

-- Divisions outside of the result columns
SELECT id FROM integer_division WHERE a / b = 3 ORDER BY id;
SELECT a / b AS quotient, count(*) FROM integer_division GROUP BY a / b ORDER BY a / b;

-- Divisions with a non-integer operand are no integer divisions
SELECT id, n / b AS numeric_int, a / n AS int_numeric, f / b AS float_int, a / f AS int_float, a / 2.0 AS int_numeric_const,
       a::float8 / b AS cast_float
FROM integer_division_pg ORDER BY id;
SELECT id, n / b AS numeric_int, a / n AS int_numeric, f / b AS float_int, a / f AS int_float, a / 2.0 AS int_numeric_const,
       a::float8 / b AS cast_float
FROM integer_division ORDER BY id;

-- Errors of the integer division are errors in DuckDB too
SELECT id, a / (b - 2) FROM integer_division ORDER BY id;
SELECT (-2147483648) / (b - 3) FROM integer_division WHERE id = 1;

-- A query that mixes a Postgres table and a DuckLake table
SELECT p.id, p.a / d.b AS int_int FROM integer_division_pg p JOIN integer_division d USING (id) ORDER BY id;

DROP TABLE integer_division, integer_division_pg;
