-- ============================================================
-- Volatile buffer
-- ============================================================
-- A pg_ducklake-only write tier, enabled per table with
--   CREATE TABLE ... USING ducklake WITH (ducklake.volatile_buffer = true)
-- INSERT and COPY FROM land in a PostgreSQL heap table, and DELETE of rows that
-- are already in data files records their row ids in a second heap table.
-- Buffered changes have no DuckLake row id or snapshot id: queries through
-- pg_ducklake see them, other DuckLake readers and time travel do not, until
-- ducklake.flush_volatile_buffer() writes them out. DuckLake data inlining is
-- turned off for these tables. UPDATE, MERGE, DELETE ... RETURNING, INSERT ...
-- ON CONFLICT and ALTER TABLE are not supported on them.

-- Snapshot created by the last flush of each table. Inside a transaction block
-- a reader's DuckLake snapshot can predate a flush it otherwise sees; such a
-- statement fails with a serialization error instead of missing rows.
CREATE TABLE ducklake.volatile_buffer (
    relid oid PRIMARY KEY,
    flushed_snapshot bigint NOT NULL
);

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

-- Write the table's buffered rows to data files and its buffered deletes to
-- delete files, as one DuckLake snapshot. Takes an ACCESS EXCLUSIVE lock on the
-- table for the duration, so it blocks reads and writes. Only the table owner
-- may call it.
CREATE FUNCTION ducklake.flush_volatile_buffer(tbl regclass)
    RETURNS void
    AS 'MODULE_PATHNAME', 'ducklake_flush_volatile_buffer'
    LANGUAGE C STRICT;
