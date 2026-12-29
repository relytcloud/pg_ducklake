-- A cast to NUMERIC without a precision keeps all digits in Postgres. DuckDB reads that type as DECIMAL(18,3), so such
-- a cast gets a type that depends on the type of the value. Every query runs on the Postgres table first, then on the
-- DuckLake table.
CREATE TABLE numeric_cast_pg(
    id int, d float8, r float4, i2 int2, i4 int4, i8 int8, n numeric(10,8), n2 numeric(12,4), t text, v varchar(20)
);
INSERT INTO numeric_cast_pg VALUES
    (1, -0.12345678, 0.1, 32767, 2147483647, 9223372036854775807, 1.23456789, 1234.5678, '0.12345678', '3.14159265'),
    (2, 123456789012345, -2.5, -32768, -2147483648, -9223372036854775808, -0.00000001, 0, '-1e-7', '12345678901234'),
    (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);
CREATE TABLE numeric_cast (LIKE numeric_cast_pg) USING ducklake;
INSERT INTO numeric_cast SELECT * FROM numeric_cast_pg;
CREATE TABLE numeric_round_pg(id int, d float8);
INSERT INTO numeric_round_pg VALUES
    (1, 0.015), (2, 1.005), (3, 2.675), (4, -8.075), (5, 457.58481756945775), (6, 1.5), (7, 1e20), (8, NULL);
CREATE TABLE numeric_round (LIKE numeric_round_pg) USING ducklake;
INSERT INTO numeric_round SELECT * FROM numeric_round_pg;

SELECT d::numeric, r::numeric, t::numeric, v::numeric FROM numeric_cast_pg ORDER BY id;
SELECT d::numeric, r::numeric, t::numeric, v::numeric FROM numeric_cast ORDER BY id;
SELECT i2::numeric, i4::numeric, i8::numeric FROM numeric_cast_pg ORDER BY id;
SELECT i2::numeric, i4::numeric, i8::numeric FROM numeric_cast ORDER BY id;
-- These already are exact in DuckDB
SELECT n::numeric, n2::numeric, n::numeric = n AS same FROM numeric_cast_pg ORDER BY id;
SELECT n::numeric, n2::numeric, n::numeric = n AS same FROM numeric_cast ORDER BY id;
-- The value is also right inside of the query
SELECT id FROM numeric_cast_pg WHERE d::numeric = -0.12345678 AND r::numeric = 0.1 AND t::numeric > 0.1234;
SELECT id FROM numeric_cast WHERE d::numeric = -0.12345678 AND r::numeric = 0.1 AND t::numeric > 0.1234;
SELECT d::numeric::text, i4::numeric::text, n::numeric::text FROM numeric_cast_pg ORDER BY id;
SELECT d::numeric::text, i4::numeric::text, n::numeric::text FROM numeric_cast ORDER BY id;
SELECT sum(d::numeric), sum(i8::numeric), max(n::numeric) FROM numeric_cast_pg WHERE id = 1;
SELECT sum(d::numeric), sum(i8::numeric), max(n::numeric) FROM numeric_cast WHERE id = 1;
SELECT i8::numeric * 2 AS mul, i4::numeric * n AS mul_n, i4::numeric % 10 AS mod FROM numeric_cast_pg WHERE id = 1;
SELECT i8::numeric * 2 AS mul, i4::numeric * n AS mul_n, i4::numeric % 10 AS mod FROM numeric_cast WHERE id = 1;
SELECT (d * 1e18)::numeric AS large, (d * 1e-5)::numeric AS small, 'NaN'::float8::numeric AS nan
FROM numeric_cast_pg WHERE id = 1;
SELECT (d * 1e18)::numeric AS large, (d * 1e-5)::numeric AS small, 'NaN'::float8::numeric AS nan
FROM numeric_cast WHERE id = 1;
-- A precision is applied as before
SELECT d::numeric(10,8), d::numeric::numeric(10,4), t::numeric(5,2), n::numeric(6,2) FROM numeric_cast_pg WHERE id = 1;
SELECT d::numeric(10,8), d::numeric::numeric(10,4), t::numeric(5,2), n::numeric(6,2) FROM numeric_cast WHERE id = 1;

-- Arrays
SELECT ARRAY[d, 0.5]::numeric[] AS d, ARRAY[r]::numeric[] AS r, ARRAY[i8, 1]::numeric[] AS i8, ARRAY[t]::numeric[] AS t,
       ARRAY[n]::numeric[] AS n
FROM numeric_cast_pg WHERE id = 1;
SELECT ARRAY[d, 0.5]::numeric[] AS d, ARRAY[r]::numeric[] AS r, ARRAY[i8, 1]::numeric[] AS i8, ARRAY[t]::numeric[] AS t,
       ARRAY[n]::numeric[] AS n
FROM numeric_cast WHERE id = 1;

-- Rounding gives the result of Postgres, where the value is a decimal. As a DOUBLE most of these are slightly smaller.
SELECT round(d::numeric, 2), round(d::numeric), round(d::numeric, -1) AS tens FROM numeric_round_pg ORDER BY id;
SELECT round(d::numeric, 2), round(d::numeric), round(d::numeric, -1) AS tens FROM numeric_round ORDER BY id;
SELECT trunc(d::numeric, 2), trunc(d::numeric), ceil(d::numeric), ceiling(d::numeric), floor(d::numeric)
FROM numeric_round_pg ORDER BY id;
SELECT trunc(d::numeric, 2), trunc(d::numeric), ceil(d::numeric), ceiling(d::numeric), floor(d::numeric)
FROM numeric_round ORDER BY id;
-- 0.1 + 0.2 is slightly more than 0.3 and 0.29 slightly less as a DOUBLE
SELECT ceil(((0.1::float8 + 0.2::float8) * 10)::numeric), trunc(0.29::float8::numeric, 2) FROM numeric_round_pg WHERE id = 1;
SELECT ceil(((0.1::float8 + 0.2::float8) * 10)::numeric), trunc(0.29::float8::numeric, 2) FROM numeric_round WHERE id = 1;
SELECT round(d::numeric * 1.5, 2) AS mul, round(-d::numeric, 2) AS minus, round(coalesce(d::numeric, 0), 2) AS coalesce
FROM numeric_round_pg WHERE id <> 7 ORDER BY id;
SELECT round(d::numeric * 1.5, 2) AS mul, round(-d::numeric, 2) AS minus, round(coalesce(d::numeric, 0), 2) AS coalesce
FROM numeric_round WHERE id <> 7 ORDER BY id;
SELECT round(sum(d::numeric), 2) AS sum, round(avg(d)::numeric, 2) AS avg, round(max(d::numeric), 2) AS max
FROM numeric_round_pg WHERE id IN (1, 6);
SELECT round(sum(d::numeric), 2) AS sum, round(avg(d)::numeric, 2) AS avg, round(max(d::numeric), 2) AS max
FROM numeric_round WHERE id IN (1, 6);
-- An exact NUMERIC is rounded as DECIMAL
SELECT round(n::numeric, 2), round(n * 2, 2), round(i4::numeric, -2) FROM numeric_cast_pg WHERE id = 1;
SELECT round(n::numeric, 2), round(n * 2, 2), round(i4::numeric, -2) FROM numeric_cast WHERE id = 1;


-- A numeric column that gets such a value
INSERT INTO numeric_cast(id, n) SELECT 4, d::numeric FROM numeric_cast WHERE id = 1;
SELECT n FROM numeric_cast WHERE id = 4;
-- New tables keep the column types of Postgres; a numeric column of a DuckLake table without a precision is a
-- DECIMAL(18,3)
CREATE TABLE numeric_ctas_pg AS
SELECT d::numeric AS d, n::numeric AS n, i8::numeric AS i8 FROM numeric_cast WHERE id = 1;
SELECT * FROM numeric_ctas_pg;
CREATE TABLE numeric_ctas USING ducklake AS
SELECT d::numeric AS d, n::numeric AS n, i4::numeric AS i4 FROM numeric_cast WHERE id = 1;
SELECT * FROM numeric_ctas;
SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute
WHERE attrelid = 'numeric_ctas'::regclass AND attnum > 0 ORDER BY attnum;

PREPARE numeric_cast_param(float8, text) AS
SELECT $1::numeric AS d, round($1::numeric, 2) AS r, $2::numeric AS t FROM numeric_cast WHERE id = 1;
EXECUTE numeric_cast_param(1.005, '0.12345');
DEALLOCATE numeric_cast_param;

DROP TABLE numeric_ctas, numeric_ctas_pg, numeric_round, numeric_round_pg, numeric_cast, numeric_cast_pg;
