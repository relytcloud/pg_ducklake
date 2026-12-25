-- DuckDB settings with the shared worker: a backend sets session-scoped ones for
-- itself, engine-wide ones come from ducklake.worker_duckdb_settings, which is
-- set per database and applied when the worker starts.
SET ducklake.use_shared_worker = on;
CREATE PROCEDURE sws_restart_worker() LANGUAGE plpgsql AS $$
BEGIN
	PERFORM pg_terminate_backend(worker_pid) FROM ducklake.worker_stats();
	WHILE EXISTS (SELECT 1 FROM ducklake.worker_stats() WHERE worker_pid IS NOT NULL) LOOP
		PERFORM pg_sleep(0.01);
	END LOOP;
END $$;

-- A backend cannot change an engine-wide setting; the error says where to set it.
SELECT ducklake.raw_query($$ SET disabled_optimizers = 'top_n' $$);
-- DuckDB has a session scope for these, but the engine reads the global value.
SELECT ducklake.raw_query($$ SET allocator_background_threads = true $$);
SELECT ducklake.raw_query($$ SET SESSION wal_autocheckpoint_entries = 10 $$);
SELECT ducklake.raw_query($$ PRAGMA force_checkpoint $$);

-- Only engine-wide settings are accepted, and only from a superuser.
ALTER DATABASE :"DBNAME" SET ducklake.worker_duckdb_settings = 'threads';
ALTER DATABASE :"DBNAME" SET ducklake.worker_duckdb_settings = 'threads = 2; ''x';
ALTER DATABASE :"DBNAME" SET ducklake.worker_duckdb_settings = 'thread = 2';
ALTER DATABASE :"DBNAME" SET ducklake.worker_duckdb_settings = 'threads = 2; default_null_order = ''nulls_last''';
ALTER DATABASE :"DBNAME" SET ducklake.worker_duckdb_settings = 'search_path = ''main''';
CREATE ROLE sws_user;
SET ROLE sws_user;
SET ducklake.worker_duckdb_settings = 'threads = 2';
SHOW ducklake.worker_duckdb_settings;
RESET ROLE;

-- The worker applies the database's settings when it starts.
ALTER DATABASE :"DBNAME" SET ducklake.worker_duckdb_settings =
	$$threads = 3; disabled_optimizers = 'top_n,late_materialization'; allocator_flush_threshold = '64MiB';$$;
CALL sws_restart_worker();
\c -
SET ducklake.use_shared_worker = on;
SELECT ducklake.raw_query($$
	SELECT CASE WHEN current_setting('threads') = 3
	                 AND current_setting('disabled_optimizers') = 'top_n,late_materialization'
	                 AND (SELECT value FROM duckdb_settings() WHERE name = 'allocator_flush_threshold') = '64MiB'
	            THEN 'applied' ELSE error('database settings not applied') END $$);
-- A session setting stays with the backend that set it.
SELECT ducklake.raw_query($$ SET preserve_insertion_order = false $$);
SELECT ducklake.raw_query($$ SET ducklake_max_retry_count = 3 $$);
\c -
SET ducklake.use_shared_worker = on;
SELECT ducklake.raw_query($$
	SELECT CASE WHEN current_setting('preserve_insertion_order') AND current_setting('ducklake_max_retry_count') = 10
	                 AND current_setting('threads') = 3
	            THEN 'clean' ELSE error('session setting leaked') END $$);

-- A locked configuration: backends change nothing but what allowed_configs
-- names, and the worker still applies each backend's time zone and table path.
ALTER DATABASE :"DBNAME" SET ducklake.worker_duckdb_settings =
	$$lock_configuration = true; allowed_configs = ['default_order']; threads = 2$$;
CALL sws_restart_worker();
\c -
SET ducklake.use_shared_worker = on;
SET TimeZone = 'Asia/Tokyo';
SELECT ducklake.raw_query($$
	SELECT CASE WHEN current_setting('lock_configuration') AND current_setting('threads') = 2
	                 AND current_setting('TimeZone') = 'Asia/Tokyo'
	            THEN 'locked' ELSE error('database settings not applied') END $$);
RESET TimeZone;
SELECT ducklake.raw_query($$ SET default_null_order = 'nulls_last' $$);
SELECT ducklake.raw_query($$ SET TimeZone = 'UTC' $$);
SELECT ducklake.raw_query($$ SET default_order = 'desc' $$);
SELECT ducklake.raw_query($$ SET VARIABLE sws_v = 1 $$);
CREATE TABLE sws_locked (i int) USING ducklake;
INSERT INTO sws_locked VALUES (1), (2);
SELECT count(*) FROM sws_locked;
DROP TABLE sws_locked;

-- A setting the worker cannot apply keeps it from starting, and says why.
ALTER DATABASE :"DBNAME" SET ducklake.worker_duckdb_settings = 'threads = 0';
CALL sws_restart_worker();
\c -
SET ducklake.use_shared_worker = on;
SELECT ducklake.raw_query($$ SELECT 1 $$);
-- Extension settings are only known to the worker.
ALTER DATABASE :"DBNAME" SET ducklake.worker_duckdb_settings = 'ducklake_max_retry_count = 3';
SELECT ducklake.raw_query($$ SELECT 1 $$);

ALTER DATABASE :"DBNAME" RESET ducklake.worker_duckdb_settings;
\c -
SET ducklake.use_shared_worker = on;
SELECT ducklake.raw_query($$
	SELECT CASE WHEN NOT current_setting('lock_configuration') AND current_setting('disabled_optimizers') = ''
	            THEN 'reset' ELSE error('database settings kept') END $$);
DROP PROCEDURE sws_restart_worker();
DROP ROLE sws_user;
