-- The values were stored in the wrong columns, or the statement
-- failed, when the column list of an INSERT into a DuckDB table was not in the
-- order of the table columns.
CREATE TABLE insert_column_order_source (id int, x text, y text);
INSERT INTO insert_column_order_source VALUES (1, 'x1', 'y1'), (2, 'x2', 'y2'), (3, NULL, 'y3');
CREATE TABLE insert_column_order (a text, b text, n int DEFAULT 42, d text DEFAULT upper('def')) USING ducklake;

-- INSERT ... SELECT, a is always stored in a
INSERT INTO insert_column_order (b, a) SELECT y, x FROM insert_column_order_source;
INSERT INTO insert_column_order (n, b, a) SELECT id, y, x FROM insert_column_order_source WHERE id = 1;
INSERT INTO insert_column_order (d, n, b, a) SELECT 'd', id, y, x FROM insert_column_order_source WHERE id = 1;
-- The table order still works, with all or some of the columns
INSERT INTO insert_column_order SELECT x, y, id, 'd' FROM insert_column_order_source WHERE id = 2;
INSERT INTO insert_column_order (a, b) SELECT x, y FROM insert_column_order_source WHERE id = 2;
INSERT INTO insert_column_order (b, d) SELECT y, x FROM insert_column_order_source WHERE id = 2;
SELECT * FROM insert_column_order ORDER BY a, b, n, d;
TRUNCATE insert_column_order;

-- Multi-row VALUES, also with DEFAULT for some of the rows
INSERT INTO insert_column_order (b, a) VALUES ('b1', 'a1'), ('b2', 'a2');
INSERT INTO insert_column_order (d, n, b, a) VALUES ('d3', 3, 'b3', 'a3'), (DEFAULT, DEFAULT, NULL, 'a4');
INSERT INTO insert_column_order (n, a) VALUES (5, 'a5'), (3 + 3, 'a' || '6');
INSERT INTO insert_column_order (a, b) VALUES ('a7', 'b7'), ('a8', 'b8');
-- Single-row VALUES
INSERT INTO insert_column_order (b, a) VALUES ('b9', 'a9');
SELECT * FROM insert_column_order ORDER BY a;
TRUNCATE insert_column_order;

-- Constants without a type, which the parser moves out of the SELECT
INSERT INTO insert_column_order (b, a) SELECT 'b1', x FROM insert_column_order_source WHERE id = 1;
INSERT INTO insert_column_order (b, a) SELECT y, 'a2' FROM insert_column_order_source WHERE id = 2;
INSERT INTO insert_column_order (n, b, a) SELECT '3', 'b3', 'a3';
INSERT INTO insert_column_order (a, b) SELECT 'a4', 'b4';
SELECT * FROM insert_column_order ORDER BY a;
TRUNCATE insert_column_order;

-- Parameters, with and without a type
PREPARE insert_column_order_untyped AS INSERT INTO insert_column_order (d, n, a) SELECT $1, id, $2 FROM insert_column_order_source WHERE id = 1;
EXECUTE insert_column_order_untyped('d1', 'a1');
PREPARE insert_column_order_typed(text, int) AS INSERT INTO insert_column_order (d, n, a) SELECT $1, $2, x FROM insert_column_order_source WHERE id = 2;
EXECUTE insert_column_order_typed('d2', 22);
PREPARE insert_column_order_values AS INSERT INTO insert_column_order (d, n, a) VALUES ($1, $2, $3), ('d4', 4, 'a4');
EXECUTE insert_column_order_values('d3', 3, 'a3');
SELECT * FROM insert_column_order ORDER BY n;
TRUNCATE insert_column_order;
DO $$
DECLARE
    v_a text := 'a';
    v_n int := 7;
BEGIN
    INSERT INTO insert_column_order (d, n, a) SELECT y, v_n, v_a FROM insert_column_order_source WHERE id = 1;
END
$$;
SELECT * FROM insert_column_order;
TRUNCATE insert_column_order;

-- Other kinds of source queries
INSERT INTO insert_column_order (n, b, a) SELECT id, y, x FROM insert_column_order_source ORDER BY id DESC LIMIT 1;
INSERT INTO insert_column_order (n, b, a) SELECT 10, 'b10'::text, 'a10'::text UNION ALL SELECT 11, 'b11', 'a11';
INSERT INTO insert_column_order (n, b, a) WITH c AS (SELECT 20 AS n, 'b20'::text AS b, 'a20'::text AS a) SELECT * FROM c;
WITH c AS (SELECT 21 AS n, 'b21'::text AS b, 'a21'::text AS a) INSERT INTO insert_column_order (n, b, a) SELECT * FROM c;
INSERT INTO insert_column_order (n, b, a) SELECT 30 AS same, 'b30'::text AS same, 'a30'::text AS same;
INSERT INTO insert_column_order (n, b, a) SELECT count(*) + 40, max(y), min(x) FROM insert_column_order_source;
INSERT INTO insert_column_order (n, b, a) SELECT unnest(ARRAY[50, 51]), 'b50'::text, 'a50'::text;
INSERT INTO insert_column_order (n, b, a) SELECT r['n']::int, r['b']::text, r['a']::text FROM ducklake.query($$ SELECT 'a60' AS a, 'b60' AS b, 60 AS n $$) r;
INSERT INTO insert_column_order (b, a) SELECT a, b FROM insert_column_order WHERE n = 60;
SELECT * FROM insert_column_order ORDER BY n, a;
DROP TABLE insert_column_order;

-- Assignment casts, and names that need quotes
CREATE TABLE insert_column_order ("select" int, "Mixed ""Case" numeric(10, 2), "from" varchar(3)) USING ducklake;
INSERT INTO insert_column_order ("from", "Mixed ""Case", "select") SELECT id, id * 1.5, id::bigint AS "A b" FROM insert_column_order_source;
INSERT INTO insert_column_order ("from", "Mixed ""Case", "select") VALUES (4, 4.125, 4::bigint), (5, 5, 5);
SELECT * FROM insert_column_order ORDER BY 1;

-- Columns that were dropped and added
ALTER TABLE insert_column_order DROP COLUMN "Mixed ""Case";
ALTER TABLE insert_column_order ADD COLUMN z int;
INSERT INTO insert_column_order (z, "from", "select") SELECT 1, 'f', 6;
INSERT INTO insert_column_order (z, "from", "select") VALUES (2, 'g', 7), (3, 'h', 8);
SELECT * FROM insert_column_order WHERE z IS NOT NULL ORDER BY 1;
DROP TABLE insert_column_order;

DEALLOCATE insert_column_order_untyped;
DEALLOCATE insert_column_order_typed;
DEALLOCATE insert_column_order_values;
DROP TABLE insert_column_order_source;
