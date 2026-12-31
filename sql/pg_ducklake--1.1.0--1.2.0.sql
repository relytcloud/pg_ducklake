-- ============================================================
-- Data path
-- ============================================================
-- CREATE EXTENSION stores <data directory>/pg_ducklake/<database oid>/ as the
-- data path of a new catalog, so every database has its own directory. A
-- catalog that exists keeps the path it has stored: before 1.2.0 that was
-- <data directory>/pg_ducklake/ for every database of a cluster.

--
-- ducklake.cleanup_orphaned_files() (defined in 1.0.0) deletes every data file
-- below the data path that the catalog does not know and returns their paths.
-- It now fails without deleting anything where another database of the
-- cluster may store files below the same path, because those would be deleted
-- too: a data path that is <data directory>/pg_ducklake/ while the cluster has
-- other databases, or the directory of a database this one was copied from or
-- to (CREATE DATABASE ... TEMPLATE).

-- ============================================================
-- Volatile buffer
-- ============================================================
-- A pg_ducklake-only write tier, enabled per table with
--   CREATE TABLE ... USING ducklake WITH (ducklake.volatile_buffer = true)
-- or, on an existing table, switched with
--   ALTER TABLE ... SET (ducklake.volatile_buffer = true | false)
-- where switching it on first writes the table's inlined data and inlined
-- deletes to files, and switching it off flushes the buffer first.
-- INSERT and COPY FROM land in a PostgreSQL heap table, and DELETE of rows that
-- are already in DuckLake records them in a second heap table, as one bitmap of
-- row positions per data file. UPDATE and MERGE remove the old row versions the
-- same way and buffer the new ones. A DELETE, UPDATE or MERGE of a row that
-- another transaction removed meanwhile fails with a serialization error.
-- Buffered changes have no DuckLake row id or snapshot id: queries through
-- pg_ducklake see them, other DuckLake readers and time travel do not, until a
-- flush writes them to DuckLake. ALTER TABLE flushes the buffer before it
-- changes the columns. RETURNING on DELETE, UPDATE and MERGE, INSERT ... ON
-- CONFLICT and MERGE ... WHEN NOT MATCHED BY SOURCE are not supported on these
-- tables.
-- ducklake.rewrite_data_files() and ducklake.merge_adjacent_files() lock the
-- data files they rewrite until their transaction ends: a DELETE, UPDATE or
-- MERGE of rows in those files waits, and fails with a serialization error if
-- the compaction commits. They leave alone a file that has buffered deletes,
-- which a flush has to write first, and need the READ COMMITTED isolation
-- level. The maintenance worker compacts such a table a few files per
-- transaction.

-- One row per table with a volatile buffer. The buffer keeps two generations
-- in the heap tables ducklake.volatile_data_<relid>_<slot> and
-- ducklake.volatile_delete_<relid>_<slot>: writes go to slot (generation % 2),
-- and a flush starts the next generation, writes the previous one to DuckLake
-- and truncates its slot. A volatile_delete table has one row per data file
-- with deleted rows: (data_file_id bigint PRIMARY KEY, row_count integer,
-- positions bytea), where positions is a roaring bitmap of the deleted row
-- positions in that file and row_count its cardinality. flushed_snapshot is
-- the snapshot created by the last flush, or -1. Inside a transaction block a reader's DuckLake snapshot can
-- predate a flush; such a statement fails with a serialization error instead of
-- missing rows.
CREATE TABLE ducklake.volatile_buffer (
    relid oid PRIMARY KEY,
    generation bigint NOT NULL DEFAULT 0,
    flushed_snapshot bigint NOT NULL DEFAULT -1
) USING heap;

DO $$
DECLARE
    role_name text;
BEGIN
    FOREACH role_name IN ARRAY ARRAY[
        current_setting('ducklake.superuser_role'),
        current_setting('ducklake.writer_role'),
        current_setting('ducklake.reader_role')
    ] LOOP
        IF role_name != '' AND EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = role_name) THEN
            EXECUTE format('GRANT ALL ON ducklake.volatile_buffer TO %I', role_name);
        END IF;
    END LOOP;
END
$$;

-- Union of two serialized roaring bitmaps of row positions (the bitmap of a
-- DuckLake deletion vector, 64-bit portable format). With error_if_conflict it
-- raises a serialization failure when the bitmaps share a position: the
-- tombstone upsert of DELETE, UPDATE and MERGE uses that to detect a row that a
-- concurrent transaction removed first.
CREATE FUNCTION ducklake._merge_roaring_bitmap(existing bytea, added bytea, error_if_conflict boolean)
    RETURNS bytea
    AS 'MODULE_PATHNAME', 'ducklake_merge_roaring_bitmap'
    LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;

-- Write the table's buffered rows and deletes to DuckLake as one snapshot. A
-- flush always writes data files and delete files, whatever the table's
-- data_inlining_row_limit: deleted rows are recorded by data file and position,
-- which inlined rows do not have. Writers and readers keep
-- running while the data is written; the table is locked exclusively only for
-- two short moments, to switch writers to an empty buffer and to commit. The
-- procedure commits between its steps, so it cannot run inside a transaction
-- block. Only the table owner may call it. The maintenance worker flushes every
-- volatile buffer when ducklake.maintenance_flush_volatile_buffer is on.
CREATE PROCEDURE ducklake.flush_volatile_buffer(tbl regclass)
    AS 'MODULE_PATHNAME', 'ducklake_flush_volatile_buffer'
    LANGUAGE C;

-- ============================================================
-- Adding data files
-- ============================================================
-- Register existing Parquet files as data of a table, without copying them:
--   SELECT ducklake.add_data_files('events', 's3://bucket/events/*.parquet');
-- A path may be a glob. Columns are matched by name. The table owns its files
-- from then on: maintenance deletes a file once compaction has replaced it.
-- A file that the catalog already knows, in any table or snapshot, is refused:
-- adding it twice would duplicate its rows and make deletes miss some of them.
-- Files that open transactions added or are writing, this one included, are not
-- seen: only add files that nothing else is using.
-- In a table with a volatile buffer, rows of an added file can be updated or
-- deleted only once the transaction that added it has committed.
--   allow_missing: accept files that lack columns of the table; they read as
--     the column's default.
--   ignore_extra_columns: accept files with columns the table does not have.
--   hive_partitioning: take columns from key=value directory names; NULL
--     detects it.
-- Needs the INSERT privilege on the table and, for a local path outside the
-- DuckLake data directories, those of pg_read_server_files and
-- pg_write_server_files. Tables with triggers, rules or row-level security are
-- refused, like for INSERT.

-- native
CREATE FUNCTION ducklake.add_data_files(tbl regclass, path text,
                                        allow_missing boolean DEFAULT false,
                                        ignore_extra_columns boolean DEFAULT false,
                                        hive_partitioning boolean DEFAULT NULL)
    RETURNS void
    SET search_path = pg_catalog, pg_temp
    AS 'MODULE_PATHNAME', 'ducklake_add_data_file'
    LANGUAGE C;

-- native
CREATE FUNCTION ducklake.add_data_files(tbl regclass, paths text[],
                                        allow_missing boolean DEFAULT false,
                                        ignore_extra_columns boolean DEFAULT false,
                                        hive_partitioning boolean DEFAULT NULL)
    RETURNS void
    SET search_path = pg_catalog, pg_temp
    AS 'MODULE_PATHNAME', 'ducklake_add_data_files'
    LANGUAGE C;

-- ============================================================
-- Shared DuckDB worker
-- ============================================================
-- Backends do not run DuckDB themselves: one background worker per database
-- hosts the DuckDB engine and runs every DuckDB statement of that database's
-- backends (see docs/shared_worker.md). pg_ducklake must therefore be listed
-- in shared_preload_libraries. Functions of earlier versions keep their
-- definition and act on the worker:
--   ducklake.recycle_ddb() discards the calling backend's connection in the
--     worker (session-local DuckDB settings, variables, temporary objects) and
--     its DuckLake attach with the catalog cached there; the next statement
--     gets fresh ones. Other backends and the engine itself are not affected.
--   ducklake.raw_query(text) runs the statement on the calling backend's
--     connection in the worker; statements that would change the engine for
--     other backends (engine-wide SET, ATTACH or DETACH of the catalogs
--     backends share, checkpoint PRAGMAs) are refused. Secrets it creates and
--     databases it attaches are visible to every backend of the database.
--   ducklake.last_committed_snapshot() returns the snapshot of the last commit
--     the worker made for the calling backend; NULL before the first one and
--     after ducklake.recycle_ddb(). Commits of other backends do not change it.
--     ATTACH of a local database file, INSTALL and LOAD need the privileges
--     of pg_read_server_files and pg_write_server_files.
--   ducklake.read_csv(), ducklake.read_parquet(), ducklake.query(),
--     ducklake.raw_query() and ducklake.freeze() read a local file outside the
--     DuckLake data directories (pg_ducklake under the data directory and
--     ducklake.allowed_directories) only for a role with the privileges of
--     pg_read_server_files, and write one only with pg_write_server_files.
--     The same holds for the ducklake.table_path of a new table.

-- native SRF: diagnostics for the shared per-database DuckDB worker: the
-- worker's pid, the number of dispatched queries it is serving right now, and
-- the number it has served since it started (planning a query and running it
-- count separately), then the number of pages of its arena and how many of
-- them are free (all of them once no query is running), then, since it
-- started, the number of requests that lent arena pages to a backend for the
-- rows of its answer and the number of pages lent with them. One row; the
-- columns are NULL while no worker is registered for this database.
-- Diagnostic API: granted to the superuser role only (below).
CREATE FUNCTION ducklake.worker_stats()
    RETURNS TABLE (worker_pid int, active_sessions int, total_sessions bigint,
                   arena_pages int, free_arena_pages int,
                   page_requests bigint, lent_pages bigint)
    LANGUAGE C VOLATILE PARALLEL RESTRICTED ROWS 1
    AS 'MODULE_PATHNAME', 'ducklake_worker_stats';
REVOKE ALL ON FUNCTION ducklake.worker_stats() FROM PUBLIC;

DO $$
DECLARE
    superuser_role text := current_setting('ducklake.superuser_role');
BEGIN
    IF superuser_role != '' AND EXISTS (
        SELECT FROM pg_catalog.pg_roles WHERE rolname = superuser_role
    ) THEN
        EXECUTE format('GRANT EXECUTE ON FUNCTION ducklake.worker_stats() TO %I', superuser_role);
    END IF;
END
$$;

-- ============================================================
-- Metadata sync
-- ============================================================
-- DuckDB clients that attach the catalog directly create and drop tables and
-- set sort keys without PostgreSQL seeing a statement. A row trigger on
-- ducklake.ducklake_snapshot calling ducklake._snapshot_trigger() (defined in
-- 1.0.0) mirrors such a commit into the PostgreSQL catalog: CREATE TABLE ...
-- USING ducklake for a new table, DROP TABLE for a dropped one, and a
-- ducklake_sorted index for the sort keys. Other changes (columns, views,
-- comments) are not mirrored. ducklake.enable_metadata_sync = off in the
-- committing session skips it.
--
-- A DuckLake commit inserts its snapshot row first and the rows describing the
-- change after it, so the trigger is a constraint trigger deferred to COMMIT.
-- It runs as the committing role, and an error in it fails that commit; a
-- transaction that runs SET CONSTRAINTS ... IMMEDIATE before it commits is not
-- mirrored. Before 1.2.0 the trigger fired at the insert and missed what a
-- DuckDB client committed.

-- native: true while the calling backend writes the snapshot of a commit made
-- through pg_ducklake. Such a commit is never mirrored.
CREATE FUNCTION ducklake._in_local_commit()
    RETURNS boolean
    AS 'MODULE_PATHNAME', 'ducklake_in_local_commit'
    LANGUAGE C;

DROP TRIGGER IF EXISTS ducklake_snapshot_sync_trigger ON ducklake.ducklake_snapshot;
CREATE CONSTRAINT TRIGGER ducklake_snapshot_sync_trigger
    AFTER INSERT ON ducklake.ducklake_snapshot
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW
    WHEN (NOT ducklake._in_local_commit())
    EXECUTE FUNCTION ducklake._snapshot_trigger();

-- ============================================================
-- DuckLake options
-- ============================================================
-- Each session loads the DuckLake options (ducklake.set_option) once. A row
-- trigger on ducklake.ducklake_metadata, where they are stored, notes that the
-- transaction changed one; once it commits, every other session loads the
-- options again with its next statement, or after its open transaction if that
-- has written to a DuckLake table.
CREATE FUNCTION ducklake._options_trigger()
    RETURNS trigger
    AS 'MODULE_PATHNAME', 'ducklake_options_trigger'
    LANGUAGE C;

CREATE TRIGGER ducklake_options_trigger
    AFTER INSERT OR UPDATE OR DELETE ON ducklake.ducklake_metadata
    FOR EACH ROW
    EXECUTE FUNCTION ducklake._options_trigger();

-- Deprecated: the native writer (direct insert) was removed in 1.2.0.
-- ducklake.direct_insert_stats() and ducklake.native_writer_stats() return no
-- rows; ducklake.reset_direct_insert_stats() and
-- ducklake.reset_native_writer_stats() do nothing.
-- ducklake.ensure_inlined_data_table() does nothing and returns no rows: the
-- inlined data table is created by the first insert.
