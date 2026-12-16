-- A DuckLake table is created, and filled, by an event trigger that only runs
-- for CREATE TABLE and CREATE TABLE AS. CREATE MATERIALIZED VIEW and SELECT
-- INTO with the ducklake access method would create a relation in Postgres
-- that has no table in DuckDB, so they are rejected.
CREATE TABLE matview_source AS SELECT i AS a FROM generate_series(1, 3) i;

-- The access method of the statement
CREATE MATERIALIZED VIEW matview_mv USING ducklake AS SELECT * FROM matview_source;
CREATE MATERIALIZED VIEW matview_mv USING ducklake AS SELECT * FROM matview_source WITH NO DATA;

-- The default access method
SET default_table_access_method = 'ducklake';
CREATE MATERIALIZED VIEW matview_mv AS SELECT * FROM matview_source;
CREATE MATERIALIZED VIEW matview_mv AS SELECT * FROM ducklake.query('SELECT 42 AS answer');
CREATE MATERIALIZED VIEW matview_mv AS SELECT * FROM matview_source WITH NO DATA;
CREATE MATERIALIZED VIEW IF NOT EXISTS matview_mv AS SELECT * FROM matview_source;
SELECT a INTO matview_into FROM matview_source;

-- The same statements from PL/pgSQL, where SPI executes them
DO $$
BEGIN
    CREATE MATERIALIZED VIEW matview_mv AS SELECT * FROM ducklake.query('SELECT 42 AS answer');
END
$$;
DO $$
BEGIN
    EXECUTE 'CREATE MATERIALIZED VIEW matview_mv AS SELECT * FROM matview_source';
END
$$;
DO $$
BEGIN
    EXECUTE 'SELECT a INTO matview_into FROM matview_source';
END
$$;

-- Nothing was created
SELECT relname FROM pg_class WHERE relname IN ('matview_mv', 'matview_into');

-- A materialized view that is stored in Postgres can still be created, also
-- from PL/pgSQL and from a query that DuckDB executes
CREATE MATERIALIZED VIEW matview_mv USING heap AS SELECT r['answer']::int AS answer FROM ducklake.query('SELECT 42 AS answer') r;
SELECT * FROM matview_mv;
REFRESH MATERIALIZED VIEW matview_mv;
SELECT * FROM matview_mv;
DROP MATERIALIZED VIEW matview_mv;
DO $$
DECLARE
    n bigint;
BEGIN
    FOR i IN 1..2 LOOP
        CREATE MATERIALIZED VIEW matview_mv USING heap AS SELECT * FROM matview_source;
        SELECT count(*) INTO n FROM matview_mv;
        RAISE NOTICE 'materialized view %: % rows', i, n;
        DROP MATERIALIZED VIEW matview_mv;
    END LOOP;
END
$$;

-- And so can a DuckLake table with CREATE TABLE AS
CREATE TABLE matview_ctas AS SELECT * FROM matview_source;
SELECT * FROM matview_ctas ORDER BY a;
DROP TABLE matview_ctas;
DO $$
DECLARE
    reported bigint;
    n bigint;
BEGIN
    FOR i IN 1..2 LOOP
        CREATE TABLE matview_ctas AS SELECT * FROM matview_source;
        GET DIAGNOSTICS reported = ROW_COUNT;
        SELECT count(*) INTO n FROM matview_ctas;
        RAISE NOTICE 'ducklake table %: % rows reported, % rows', i, reported, n;
        DROP TABLE matview_ctas;
    END LOOP;
END
$$;

-- With another default access method both statements work as before
RESET default_table_access_method;
SELECT a INTO matview_into FROM matview_source;
SELECT * FROM matview_into ORDER BY a;
DO $$
BEGIN
    CREATE MATERIALIZED VIEW matview_mv AS SELECT r['answer']::int AS answer FROM ducklake.query('SELECT 42 AS answer') r;
END
$$;
SELECT * FROM matview_mv;
SELECT relname, amname FROM pg_class JOIN pg_am ON pg_am.oid = relam
WHERE relname IN ('matview_mv', 'matview_into') ORDER BY relname;

DROP MATERIALIZED VIEW matview_mv;
DROP TABLE matview_into;
DROP TABLE matview_source;
