CREATE TABLE row_store_table AS
SELECT i AS id, 'hello pg_ducklake' AS msg
FROM generate_series(1, 10000) AS i;

CREATE TABLE col_store_table USING ducklake AS
SELECT *
FROM row_store_table;

SELECT * FROM col_store_table ORDER BY id DESC LIMIT 3;

DROP TABLE row_store_table;
DROP TABLE col_store_table;

-- CREATE TABLE AS EXECUTE has no SELECT to create and fill a DuckLake table from
CREATE TABLE ctas_exec_source (a int, b text);
INSERT INTO ctas_exec_source VALUES (1, 'one'), (2, 'two');
PREPARE ctas_exec_stmt AS SELECT * FROM ctas_exec_source;
CREATE TABLE ctas_exec_target USING ducklake AS EXECUTE ctas_exec_stmt;
SELECT count(*) FROM pg_class WHERE relname = 'ctas_exec_target';
-- CREATE TABLE AS SELECT and a heap table from EXECUTE still work
CREATE TABLE ctas_exec_target USING ducklake AS SELECT * FROM ctas_exec_source;
SELECT * FROM ctas_exec_target ORDER BY a;
CREATE TABLE ctas_exec_heap AS EXECUTE ctas_exec_stmt;
SELECT * FROM ctas_exec_heap ORDER BY a;
DEALLOCATE ctas_exec_stmt;
DROP TABLE ctas_exec_source, ctas_exec_target, ctas_exec_heap;
