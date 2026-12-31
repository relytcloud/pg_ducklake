-- An explicit cast to varchar(n) or char(n) truncates the string to n
-- characters. DuckDB ignores the length of these types, so such a cast needs
-- to be converted to an expression that truncates.
CREATE TABLE string_length_cast_pg (id int, s varchar(12) COLLATE "C", tx text, c char(5), n int);
INSERT INTO string_length_cast_pg VALUES
    (1, 'one', 'hello world', 'ab', 12345),
    (2, 'zlut', 'zlutoucky', 'zlut', -7),
    (3, NULL, NULL, NULL, NULL),
    (4, 'o', 'he  ', 'a  b', 0),
    (5, 'ea', 'x', '', 5);
CREATE TABLE string_length_cast (LIKE string_length_cast_pg) USING ducklake;
INSERT INTO string_length_cast SELECT * FROM string_length_cast_pg;

-- Compare the Postgres result with the DuckDB result for the same query.
SELECT id, s::varchar(2) AS value FROM string_length_cast_pg ORDER BY id;
SELECT id,
       s::varchar(1) AS varchar_1,
       tx::varchar(5) AS text_to_varchar,
       c::varchar(3) AS char_to_varchar,
       n::varchar(2) AS int_to_varchar,
       (s || tx)::varchar(4) AS expression,
       'abcdef'::varchar(2) AS constant,
       ARRAY[tx, s]::varchar(2)[] AS array_constructor,
       s::varchar(100) AS longer,
       s::varchar AS unlimited
FROM string_length_cast_pg ORDER BY id;
SELECT id,
       tx::char(3) AS text_to_char,
       s::char(2) AS varchar_to_char,
       c::char(3) AS char_to_char,
       n::char(2) AS int_to_char,
       'abcdef'::char(2) AS constant,
       tx::char AS char_1
FROM string_length_cast_pg ORDER BY id;

SELECT id, s::varchar(2) AS value FROM string_length_cast ORDER BY id;
SELECT id,
       s::varchar(1) AS varchar_1,
       tx::varchar(5) AS text_to_varchar,
       c::varchar(3) AS char_to_varchar,
       n::varchar(2) AS int_to_varchar,
       (s || tx)::varchar(4) AS expression,
       'abcdef'::varchar(2) AS constant,
       ARRAY[tx, s]::varchar(2)[] AS array_constructor,
       s::varchar(100) AS longer,
       s::varchar AS unlimited
FROM string_length_cast ORDER BY id;
SELECT id,
       tx::char(3) AS text_to_char,
       s::char(2) AS varchar_to_char,
       c::char(3) AS char_to_char,
       n::char(2) AS int_to_char,
       'abcdef'::char(2) AS constant,
       tx::char AS char_1
FROM string_length_cast ORDER BY id;

-- The truncated value is the one that the rest of the query uses
SELECT id FROM string_length_cast_pg WHERE tx::varchar(2) = 'he' ORDER BY id;
SELECT s::varchar(1) AS prefix, count(*) FROM string_length_cast_pg GROUP BY s::varchar(1) ORDER BY 1;
SELECT id, length(tx::varchar(3)) AS length, tx::varchar(3) || '|' AS varchar_concat, tx::char(3) || '|' AS char_concat,
       reverse(tx::varchar(4))::varchar(2) AS nested
FROM string_length_cast_pg ORDER BY id;
SELECT id, tx::char(4) = tx::char(2) AS char_equal, tx::varchar(4) = tx::varchar(2) AS varchar_equal
FROM string_length_cast_pg ORDER BY id;
SELECT a.id, b.id FROM string_length_cast_pg a JOIN string_length_cast_pg b ON a.s::varchar(1) = b.tx::varchar(1)
ORDER BY a.id, b.id;
SELECT DISTINCT tx::char(1) AS first FROM string_length_cast_pg ORDER BY 1;

SELECT id FROM string_length_cast WHERE tx::varchar(2) = 'he' ORDER BY id;
SELECT s::varchar(1) AS prefix, count(*) FROM string_length_cast GROUP BY s::varchar(1) ORDER BY 1;
SELECT id, length(tx::varchar(3)) AS length, tx::varchar(3) || '|' AS varchar_concat, tx::char(3) || '|' AS char_concat,
       reverse(tx::varchar(4))::varchar(2) AS nested
FROM string_length_cast ORDER BY id;
SELECT id, tx::char(4) = tx::char(2) AS char_equal, tx::varchar(4) = tx::varchar(2) AS varchar_equal
FROM string_length_cast ORDER BY id;
SELECT a.id, b.id FROM string_length_cast a JOIN string_length_cast b ON a.s::varchar(1) = b.tx::varchar(1)
ORDER BY a.id, b.id;
SELECT DISTINCT tx::char(1) AS first FROM string_length_cast ORDER BY 1;

-- The truncated value fits in a column of that type
CREATE TABLE string_length_cast_target (id int, v varchar(2), c char(3));
INSERT INTO string_length_cast_target SELECT id, tx::varchar(2), tx::char(3) FROM string_length_cast;
SELECT id, v, c, octet_length(c) FROM string_length_cast_target ORDER BY id;
DROP TABLE string_length_cast_target;

-- A DuckLake table stores the truncated value too
CREATE TABLE string_length_cast_ducklake USING ducklake AS
SELECT id, tx::varchar(2) AS v, tx::char(3) AS c FROM string_length_cast;
SELECT * FROM string_length_cast_ducklake ORDER BY id;
SELECT id, v::varchar(1) AS v1, c::char(1) AS c1 FROM string_length_cast_ducklake WHERE v::varchar(1) = 'h' ORDER BY id;
DROP TABLE string_length_cast_ducklake;

-- A prepared statement
PREPARE string_length_cast_stmt AS
SELECT id, s::varchar(2) AS v, tx::char(3) AS c FROM string_length_cast WHERE tx::varchar(1) <> 'x' ORDER BY id;
EXECUTE string_length_cast_stmt;
DEALLOCATE string_length_cast_stmt;

-- The length counts characters, not bytes
INSERT INTO string_length_cast_pg VALUES (6, U&'\017Elu\0165', U&'\017Elu\0165ou\010Dk\00FD', U&'\017Elu\0165', 1);
INSERT INTO string_length_cast VALUES (6, U&'\017Elu\0165', U&'\017Elu\0165ou\010Dk\00FD', U&'\017Elu\0165', 1);
SELECT length(s::varchar(1)) AS v1, length(tx::varchar(5)) AS v5, length(tx::char(3)) AS c3,
       tx::varchar(4) = s::varchar(4) AS same_prefix
FROM string_length_cast_pg WHERE id = 6;
SELECT length(s::varchar(1)) AS v1, length(tx::varchar(5)) AS v5, length(tx::char(3)) AS c3,
       tx::varchar(4) = s::varchar(4) AS same_prefix
FROM string_length_cast WHERE id = 6;

DROP TABLE string_length_cast, string_length_cast_pg;
