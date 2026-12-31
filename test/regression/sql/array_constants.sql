-- Array constants in queries that DuckDB executes. Postgres writes them as
-- '{1,2}', DuckDB only reads lists that are written as [1, 2].
CREATE TABLE array_constants_pg (id int, t text, n numeric(20, 8), d date, a int[], ta text[]);
INSERT INTO array_constants_pg VALUES
    (1, 'a', 1.23456789, '2024-01-01', '{1,2,3}', '{a,b}'),
    (2, 'NULL', 5, '2024-05-05', '{4,NULL}', '{NULL}'),
    (3, 'q"x', -7.5, NULL, '{}', NULL);
CREATE TABLE array_constants (LIKE array_constants_pg) USING ducklake;
INSERT INTO array_constants SELECT * FROM array_constants_pg;

-- Every query runs on the Postgres table first, then on the DuckLake table

-- Next to columns of a table, and in filters
SELECT id, '{1,2,3}'::int[] AS ints, ('{7,8,9}'::int[])[2] AS second FROM array_constants_pg ORDER BY id;
SELECT id, '{1,2,3}'::int[] AS ints, ('{7,8,9}'::int[])[2] AS second FROM array_constants ORDER BY id;
SELECT id, coalesce(ta, '{x,y}') AS texts FROM array_constants_pg ORDER BY id;
SELECT id, coalesce(ta, '{x,y}') AS texts FROM array_constants ORDER BY id;
SELECT id FROM array_constants_pg WHERE a = '{1,2,3}' ORDER BY id;
SELECT id FROM array_constants WHERE a = '{1,2,3}' ORDER BY id;
SELECT id FROM array_constants_pg WHERE id = ANY ('{1,3}') ORDER BY id;
SELECT id FROM array_constants WHERE id = ANY ('{1,3}') ORDER BY id;
SELECT id FROM array_constants_pg WHERE id <> ALL ('{1,3}') ORDER BY id;
SELECT id FROM array_constants WHERE id <> ALL ('{1,3}') ORDER BY id;
SELECT id FROM array_constants_pg WHERE id <> ALL ('{1,NULL}') ORDER BY id;
SELECT id FROM array_constants WHERE id <> ALL ('{1,NULL}') ORDER BY id;
SELECT id FROM array_constants_pg WHERE id = ANY ('{}') ORDER BY id;
SELECT id FROM array_constants WHERE id = ANY ('{}') ORDER BY id;
SELECT id FROM array_constants_pg WHERE t = ANY ('{a,"NULL"}') ORDER BY id;
SELECT id FROM array_constants WHERE t = ANY ('{a,"NULL"}') ORDER BY id;
SELECT id FROM array_constants_pg WHERE d = ANY ('{2024-01-01,2024-01-02}') ORDER BY id;
SELECT id FROM array_constants WHERE d = ANY ('{2024-01-01,2024-01-02}') ORDER BY id;
SELECT id FROM array_constants_pg WHERE ta && '{b,c}' ORDER BY id;
SELECT id FROM array_constants WHERE ta && '{b,c}' ORDER BY id;

-- Types whose elements need quotes, escapes or a typmod
SELECT s.* FROM (SELECT E'{a,"b c","d,e",f\'g,NULL,"NULL","","q\\"x","b\\\\\\\\s","[1]"}'::text[]) s(v), array_constants_pg WHERE id = 1;
SELECT s.* FROM (SELECT E'{a,"b c","d,e",f\'g,NULL,"NULL","","q\\"x","b\\\\\\\\s","[1]"}'::text[]) s(v), array_constants WHERE id = 1;
SELECT s.* FROM (SELECT '{abcdef,gh}'::varchar(3)[]) s(v), array_constants_pg WHERE id = 1;
SELECT s.* FROM (SELECT '{abcdef,gh}'::varchar(3)[]) s(v), array_constants WHERE id = 1;
SELECT s.* FROM (SELECT '{-1,-2147483648}'::int[], '{1.5,NaN,-Infinity}'::float8[]) s(i, f), array_constants_pg WHERE id = 1;
SELECT s.* FROM (SELECT '{-1,-2147483648}'::int[], '{1.5,NaN,-Infinity}'::float8[]) s(i, f), array_constants WHERE id = 1;
SELECT s.* FROM (SELECT '{2024-01-01,infinity}'::date[], '{"2024-01-01 10:00:00.123456"}'::timestamp[]) s(d, ts), array_constants_pg WHERE id = 1;
SELECT s.* FROM (SELECT '{2024-01-01,infinity}'::date[], '{"2024-01-01 10:00:00.123456"}'::timestamp[]) s(d, ts), array_constants WHERE id = 1;
SELECT s.* FROM (SELECT '{"1 day 02:00:00"}'::interval[], '{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}'::uuid[]) s(i, u), array_constants_pg WHERE id = 1;
SELECT s.* FROM (SELECT '{"1 day 02:00:00"}'::interval[], '{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}'::uuid[]) s(i, u), array_constants WHERE id = 1;
SELECT s.* FROM (SELECT '{"{\"a\":[1]}"}'::json[]) s(v), array_constants_pg WHERE id = 1;
SELECT s.* FROM (SELECT '{"{\"a\":[1]}"}'::json[]) s(v), array_constants WHERE id = 1;
SELECT s.* FROM (SELECT '{{a,NULL},{"c,d",e}}'::text[], '{NULL}'::int[]) s(nested, only_null), array_constants_pg WHERE id = 1;
SELECT s.* FROM (SELECT '{{a,NULL},{"c,d",e}}'::text[], '{NULL}'::int[]) s(nested, only_null), array_constants WHERE id = 1;

-- NUMERIC without a precision must not be rounded to three decimals
SELECT s.* FROM (SELECT '{1.23456789,2,NULL}'::numeric[]) s(v), array_constants_pg WHERE id = 1;
SELECT s.* FROM (SELECT '{1.23456789,2,NULL}'::numeric[]) s(v), array_constants WHERE id = 1;
SELECT s.* FROM (SELECT '{-0.0000001,123456789012345678}'::numeric[]) s(v), array_constants_pg WHERE id = 1;
SELECT s.* FROM (SELECT '{-0.0000001,123456789012345678}'::numeric[]) s(v), array_constants WHERE id = 1;
SELECT s.* FROM (SELECT '{100000000000000000000}'::numeric[]) s(v), array_constants_pg WHERE id = 1;
SELECT s.* FROM (SELECT '{100000000000000000000}'::numeric[]) s(v), array_constants WHERE id = 1;
SELECT s.* FROM (SELECT '{{1.23456,2},{NULL,-4}}'::numeric[]) s(v), array_constants_pg WHERE id = 1;
SELECT s.* FROM (SELECT '{{1.23456,2},{NULL,-4}}'::numeric[]) s(v), array_constants WHERE id = 1;
SELECT s.* FROM (SELECT '{1.555,2}'::numeric(5, 2)[]) s(v), array_constants_pg WHERE id = 1;
SELECT s.* FROM (SELECT '{1.555,2}'::numeric(5, 2)[]) s(v), array_constants WHERE id = 1;
SELECT s.* FROM (SELECT '{}'::numeric[], '{NULL}'::numeric[]) s(empty, only_null), array_constants_pg WHERE id = 1;
SELECT s.* FROM (SELECT '{}'::numeric[], '{NULL}'::numeric[]) s(empty, only_null), array_constants WHERE id = 1;
SELECT id FROM array_constants_pg WHERE n = ANY ('{1.23456789,5}') ORDER BY id;
SELECT id FROM array_constants WHERE n = ANY ('{1.23456789,5}') ORDER BY id;
SELECT id FROM array_constants_pg WHERE n > ALL ('{1.2345,-1}') ORDER BY id;
SELECT id FROM array_constants WHERE n > ALL ('{1.2345,-1}') ORDER BY id;
-- More than 38 digits only fit in a DOUBLE, like for a single constant
SELECT s.* FROM (SELECT '{12345678901234567890123456789012345678901,1}'::numeric[]) s(v), array_constants_pg WHERE id = 1;
SELECT s.* FROM (SELECT '{12345678901234567890123456789012345678901,1}'::numeric[]) s(v), array_constants WHERE id = 1;
-- NaN only fits in a DOUBLE too
SELECT s.* FROM (SELECT '{1.5,NaN}'::numeric[]) s(v), array_constants_pg WHERE id = 1;
SELECT s.* FROM (SELECT '{1.5,NaN}'::numeric[]) s(v), array_constants WHERE id = 1;
SELECT s.* FROM (SELECT '{NaN,1.5}'::numeric[]) s(v), array_constants_pg WHERE id = 1;
SELECT s.* FROM (SELECT '{NaN,1.5}'::numeric[]) s(v), array_constants WHERE id = 1;

-- Inserted constants
CREATE TABLE array_constants_insert (id int, a int[], ta text[]) USING ducklake;
INSERT INTO array_constants_insert VALUES (1, '{3,NULL}', '{"x,y",z}');
INSERT INTO array_constants_insert (id, a) VALUES (2, '{}');
SELECT * FROM array_constants_insert ORDER BY id;
SELECT id FROM array_constants_insert WHERE ta = '{"x,y",z}';

DROP TABLE array_constants_insert, array_constants, array_constants_pg;
