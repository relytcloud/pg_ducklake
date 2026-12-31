-- A DECIMAL whose scale is close to the maximum of its physical type must not
-- overflow when it is converted to a Postgres numeric. The physical type is a
-- 16-bit integer up to a width of 4, a 32-bit integer up to 9, a 64-bit integer
-- up to 18 and a 128-bit integer up to 38.
\x on
SELECT * FROM ducklake.query($$
SELECT 0.9999::decimal(4,4) AS dec_4_4,
       9.999::decimal(4,3) AS dec_4_3,
       0.999999999::decimal(9,9) AS dec_9_9,
       9.99999999::decimal(9,8) AS dec_9_8,
       99.9999999::decimal(9,7) AS dec_9_7,
       '0.99999999999999999'::decimal(17,17) AS dec_17_17,
       '0.999999999999999999'::decimal(18,18) AS dec_18_18,
       '9.99999999999999999'::decimal(18,17) AS dec_18_17,
       '99.9999999999999999'::decimal(18,16) AS dec_18_16,
       '0.9999999999999999999999999999999999999'::decimal(37,37) AS dec_37_37,
       '0.99999999999999999999999999999999999999'::decimal(38,38) AS dec_38_38,
       '9.9999999999999999999999999999999999999'::decimal(38,37) AS dec_38_37,
       '99.999999999999999999999999999999999999'::decimal(38,36) AS dec_38_36
$$);

-- Negative values, and values with zeros at either end of the fraction
SELECT * FROM ducklake.query($$
SELECT -0.123456789::decimal(9,9) AS dec_9_9,
       '-0.123456789012345678'::decimal(18,18) AS dec_18_18,
       '-1.23456789012345678'::decimal(18,17) AS dec_18_17,
       '-0.12345678901234567890123456789012345678'::decimal(38,38) AS dec_38_38,
       '-1.2345678901234567890123456789012345678'::decimal(38,37) AS dec_38_37,
       0.000000001::decimal(9,9) AS smallest_9_9,
       '0.00000000000000000000000000000000000001'::decimal(38,38) AS smallest_38_38,
       0.5::decimal(9,9) AS trailing_zeros,
       0::decimal(38,38) AS zero
$$);
\x off

-- Arrays
SELECT * FROM ducklake.query($$ SELECT [0.999999999, -0.000000001, NULL]::decimal(9,9)[] AS result $$);

-- Tables, in both directions
CREATE TABLE decimal_conversion_pg (id int, a numeric(9,9), b numeric(18,17), c numeric(38,38));
INSERT INTO decimal_conversion_pg VALUES
    (1, 0.999999999, 9.99999999999999999, 0.99999999999999999999999999999999999999),
    (2, -0.123456789, -1.23456789012345678, -0.12345678901234567890123456789012345678),
    (3, 0.000000001, 0.00000000000000001, 0.00000000000000000000000000000000000001);
CREATE TABLE decimal_conversion (LIKE decimal_conversion_pg) USING ducklake;
INSERT INTO decimal_conversion SELECT * FROM decimal_conversion_pg;
SELECT * FROM decimal_conversion_pg ORDER BY id;
SELECT * FROM decimal_conversion ORDER BY id;
DROP TABLE decimal_conversion, decimal_conversion_pg;

-- The minimum hugeint cannot be negated as a signed value
SELECT * FROM ducklake.query($$ SELECT '-170141183460469231731687303715884105728'::hugeint AS result $$);
SELECT * FROM ducklake.query($$ SELECT '-170141183460469231731687303715884105727'::hugeint AS result $$);
SELECT * FROM ducklake.query($$ SELECT '170141183460469231731687303715884105727'::hugeint AS result $$);
SELECT * FROM ducklake.query($$ SELECT '-170141183460469231731687303715884105.28'::decimal(38,2) AS result $$);
SELECT * FROM ducklake.query($$ SELECT '-3276.8'::decimal(5,1) AS result $$);
SELECT * FROM ducklake.query($$ SELECT '-9223372036854775808'::bigint AS result $$);

-- The same value in an array, and stored in a Postgres table
SELECT * FROM ducklake.query($$ SELECT ['-170141183460469231731687303715884105728'::hugeint, NULL, -1, 170141183460469231731687303715884105727] AS result $$);
CREATE TABLE hugeint_min AS
SELECT * FROM ducklake.query($$ SELECT '-170141183460469231731687303715884105728'::hugeint AS a $$);
SELECT a FROM hugeint_min;
DROP TABLE hugeint_min;

-- The maximum values of the unsigned types that are converted to numeric
SELECT * FROM ducklake.query($$ SELECT '340282366920938463463374607431768211455'::uhugeint AS uhugeint, 18446744073709551615::ubigint AS ubigint $$);
