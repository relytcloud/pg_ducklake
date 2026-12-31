-- DuckDB unsigned integer lists map to PostgreSQL NUMERIC arrays
SELECT * FROM ducklake.query($$
SELECT
    [0::UBIGINT, NULL, 18446744073709551615::UBIGINT] AS ubigints,
    [0::UHUGEINT, NULL, 340282366920938463463374607431768211455::UHUGEINT] AS uhugeints
$$);

-- Materializing a larger list verifies both the PostgreSQL type and array-size calculation
CREATE TABLE large_unsigned_list AS
SELECT * FROM ducklake.query($$ SELECT range(12000)::UBIGINT[] AS ubigints $$);
SELECT pg_typeof(ubigints), cardinality(ubigints), ubigints[1], ubigints[12000]
FROM large_unsigned_list;
DROP TABLE large_unsigned_list;

-- Fixed-size DuckDB ARRAYs use the same conversion path as LISTs
SELECT * FROM ducklake.query($$
SELECT [[0::UBIGINT, 1::UBIGINT],
        [18446744073709551615::UBIGINT, NULL::UBIGINT]]::UBIGINT[2][2] AS ubigints
$$);

-- Long lists of any type, also when they are nested or aggregated from a table
CREATE TABLE long_list_source USING ducklake AS SELECT g AS a FROM generate_series(1, 12000) g;
CREATE TABLE long_lists AS SELECT array_agg(a ORDER BY a) AS ints, array_agg(a::text ORDER BY a) AS texts FROM long_list_source;
CREATE TABLE long_nested_list AS
SELECT * FROM ducklake.query($$ SELECT list(range(i * 120, (i + 1) * 120)::INTEGER[] ORDER BY i) AS nested FROM range(120) t(i) $$);
SELECT pg_typeof(ints), cardinality(ints), ints[1] AS first, ints[12000] AS last FROM long_lists;
SELECT pg_typeof(texts), cardinality(texts), texts[1] AS first, texts[12000] AS last FROM long_lists;
SELECT pg_typeof(nested), array_dims(nested), nested[1][1] AS first, nested[2][1] AS second_row, nested[120][120] AS last FROM long_nested_list;
DROP TABLE long_nested_list;
DROP TABLE long_lists;
DROP TABLE long_list_source;
