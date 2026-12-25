-- DuckDB statements a user writes run in the shared worker on a connection kept
-- for the backend: session state stays with the backend, shared state is refused.
SET ducklake.use_shared_worker = on;
SELECT ducklake.raw_query($$ SET VARIABLE sws_v = 42 $$);
SELECT ducklake.raw_query($$ CREATE TEMP TABLE sws_tmp AS SELECT 7 AS x $$);
SELECT ducklake.raw_query($$ SET default_null_order = 'nulls_last' $$);
-- No session scope was asked for, but the engine is shared.
SELECT ducklake.raw_query($$ SET GLOBAL default_order = 'desc' $$);
SELECT ducklake.raw_query($$
	SELECT CASE WHEN getvariable('sws_v') = 42 AND (SELECT x FROM sws_tmp) = 7
	                 AND current_setting('default_null_order') = 'NULLS_LAST'
	                 AND current_setting('default_order') = 'DESC'
	            THEN 'kept' ELSE error('session state lost') END $$);
-- A transaction block keeps the connection.
BEGIN;
CREATE TABLE sws_t (i int) USING ducklake;
SELECT ducklake.raw_query($$ SET VARIABLE sws_v = 43 $$);
COMMIT;
SELECT ducklake.raw_query($$ SELECT CASE WHEN getvariable('sws_v') = 43 THEN 'kept' ELSE error('session state lost') END $$);
DROP TABLE sws_t;
-- Settings without a session scope would change every backend's queries.
SELECT ducklake.raw_query($$ SET threads = 1 $$);
SELECT ducklake.raw_query($$ RESET threads $$);
SELECT ducklake.raw_query($$ PRAGMA threads = 1 $$);
SELECT ducklake.raw_query($$ SET GLOBAL memory_limit = '1GB' $$);
SELECT ducklake.raw_query($$ SET lock_configuration = true $$);
-- So would replacing the catalogs backends query.
SELECT ducklake.raw_query($$ DETACH pgducklake $$);
SELECT ducklake.raw_query($$ ATTACH ':memory:' AS pgducklake $$);
SELECT ducklake.raw_query($$ ATTACH ':memory:' AS pgdl000001 $$);
-- A transaction the statement opens ends with it.
SELECT ducklake.raw_query($$ BEGIN $$);
SELECT ducklake.raw_query($$ BEGIN $$);
-- Another backend sees none of the session state.
\c -
SET ducklake.use_shared_worker = on;
SELECT ducklake.raw_query($$
	SELECT CASE WHEN getvariable('sws_v') IS NULL
	                 AND (SELECT count(*) FROM duckdb_tables() WHERE table_name = 'sws_tmp') = 0
	                 AND current_setting('default_null_order') <> 'NULLS_LAST'
	                 AND current_setting('default_order') <> 'DESC'
	            THEN 'clean' ELSE error('session state leaked') END $$);
-- recycle_ddb() starts the backend's worker session over.
SELECT ducklake.raw_query($$ SET VARIABLE sws_v = 1 $$);
CALL ducklake.recycle_ddb();
SELECT ducklake.raw_query($$ SELECT CASE WHEN getvariable('sws_v') IS NULL THEN 'clean' ELSE error('session state kept') END $$);
