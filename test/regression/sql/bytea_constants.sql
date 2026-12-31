-- Postgres writes the bytes of a BYTEA constant as one hexadecimal number, DuckDB
-- needs an escape sequence for every byte.
CREATE TABLE bytea_constants_pg (id int, b bytea);
INSERT INTO bytea_constants_pg VALUES (1, '\x01ff'), (2, 'abc'), (3, ''), (4, NULL), (5, '\x00275c22');
CREATE TABLE bytea_constants (LIKE bytea_constants_pg) USING ducklake;
INSERT INTO bytea_constants SELECT * FROM bytea_constants_pg;

-- Every query runs on the Postgres table first, then on the DuckLake table

SELECT id, '\x01ff'::bytea AS hex, 'abc'::bytea AS text, ''::bytea AS empty, NULL::bytea AS is_null FROM bytea_constants_pg WHERE id = 1;
SELECT id, '\x01ff'::bytea AS hex, 'abc'::bytea AS text, ''::bytea AS empty, NULL::bytea AS is_null FROM bytea_constants WHERE id = 1;
-- A zero byte, a single quote, a backslash and a double quote
SELECT id, '\x00275c22'::bytea AS special FROM bytea_constants_pg WHERE id = 1;
SELECT id, '\x00275c22'::bytea AS special FROM bytea_constants WHERE id = 1;
-- The output format of Postgres makes no difference
SET bytea_output = 'escape';
SELECT id, '\x01ff'::bytea AS escaped FROM bytea_constants_pg WHERE id = 1;
SELECT id, '\x01ff'::bytea AS escaped FROM bytea_constants WHERE id = 1;
RESET bytea_output;

-- Filters
SELECT id, b FROM bytea_constants_pg WHERE b = '\x01ff';
SELECT id, b FROM bytea_constants WHERE b = '\x01ff';
SELECT id, b FROM bytea_constants_pg WHERE b = '';
SELECT id, b FROM bytea_constants WHERE b = '';
SELECT id, b FROM bytea_constants_pg WHERE b IN ('\x00275c22', 'abc') ORDER BY id;
SELECT id, b FROM bytea_constants WHERE b IN ('\x00275c22', 'abc') ORDER BY id;
SELECT id, b FROM bytea_constants_pg WHERE b > '\x00ff' AND b < '\x61626364' ORDER BY id;
SELECT id, b FROM bytea_constants WHERE b > '\x00ff' AND b < '\x61626364' ORDER BY id;
SELECT id, b FROM bytea_constants_pg WHERE b BETWEEN '\x01' AND '\xff' ORDER BY id;
SELECT id, b FROM bytea_constants WHERE b BETWEEN '\x01' AND '\xff' ORDER BY id;
-- Filters that DuckDB pushes down to the scan of the Postgres table, also the bounds of the join keys
SELECT p.id, p.b FROM bytea_constants_pg p JOIN bytea_constants d USING (id) WHERE p.b = '\x01ff';
SELECT p.id, p.b FROM bytea_constants_pg p JOIN bytea_constants d USING (id) WHERE p.b IN ('\x00275c22', 'abc') ORDER BY 1;
SELECT p.id, p.b FROM bytea_constants_pg p JOIN bytea_constants d USING (id) WHERE p.b > '\x00ff' AND p.b < '\x61626364' ORDER BY 1;
SELECT p.id, p.b FROM bytea_constants_pg p JOIN bytea_constants d ON p.b = d.b WHERE d.id IN (1, 2) ORDER BY p.id;

-- Arrays
SELECT s.* FROM (SELECT '{"\\x01ff",NULL,"","\\x00275c22"}'::bytea[], '{{"\\x00"},{"\\xff"}}'::bytea[]) s(v, nested), bytea_constants_pg WHERE id = 1;
SELECT s.* FROM (SELECT '{"\\x01ff",NULL,"","\\x00275c22"}'::bytea[], '{{"\\x00"},{"\\xff"}}'::bytea[]) s(v, nested), bytea_constants WHERE id = 1;
SELECT id, b FROM bytea_constants_pg WHERE b = ANY ('{"\\x01ff",""}') ORDER BY id;
SELECT id, b FROM bytea_constants WHERE b = ANY ('{"\\x01ff",""}') ORDER BY id;

-- Column defaults and inserted constants
CREATE TABLE bytea_constants_default (id int, b bytea DEFAULT '\xfe01') USING ducklake;
INSERT INTO bytea_constants_default VALUES (1, '\x01ff');
INSERT INTO bytea_constants_default (id) VALUES (2);
SELECT * FROM bytea_constants_default ORDER BY id;

DROP TABLE bytea_constants_default, bytea_constants, bytea_constants_pg;
