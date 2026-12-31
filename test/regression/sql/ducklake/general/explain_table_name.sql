-- Upstream: test/sql/general/explain_table_name.test
-- EXPLAIN names DuckLake scans by catalog, schema and table like DuckDB table scans.
-- Nested schemas (CREATE SCHEMA a.b) have no PostgreSQL spelling, so that case is omitted.
CREATE SCHEMA upstream_explain_sales;
CREATE SCHEMA "upstream_explain_sales.eu";
CREATE TABLE upstream_explain_orders (i integer) USING ducklake;
CREATE TABLE upstream_explain_sales.orders (i integer) USING ducklake;
CREATE TABLE "upstream_explain_sales.eu".orders (i integer) USING ducklake;

CREATE FUNCTION upstream_explain_table_line(query text) RETURNS text
LANGUAGE plpgsql AS $fn$
DECLARE
  line text;
BEGIN
  FOR line IN EXECUTE 'EXPLAIN ' || query LOOP
    IF line ~ 'Table: ' THEN
      RETURN substring(line FROM 'Table: [^ ]+');
    END IF;
  END LOOP;
  RETURN NULL;
END
$fn$;

SELECT upstream_explain_table_line('SELECT * FROM upstream_explain_orders');
SELECT upstream_explain_table_line('SELECT * FROM upstream_explain_sales.orders');
SELECT upstream_explain_table_line('SELECT * FROM "upstream_explain_sales.eu".orders');

DROP FUNCTION upstream_explain_table_line(text);
DROP TABLE upstream_explain_orders;
DROP TABLE upstream_explain_sales.orders;
DROP TABLE "upstream_explain_sales.eu".orders;
DROP SCHEMA upstream_explain_sales;
DROP SCHEMA "upstream_explain_sales.eu";
