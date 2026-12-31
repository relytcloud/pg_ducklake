# Catalog migration e2e test: a lake created by pg_ducklake 1.0.0 (DuckLake
# catalog format 1.0) keeps working under the current binary, and
# ALTER EXTENSION pg_ducklake UPDATE migrates it to format 1.1 in place.

import uuid

import pytest

from conftest import Lake, active_file_counts

INLINE_LIMIT = 10
OLD_SYSTEM_COLUMNS = {"row_id", "begin_snapshot", "end_snapshot"}
NEW_SYSTEM_COLUMNS = {f"_ducklake_{c}" for c in OLD_SYSTEM_COLUMNS}
TABLES = ("inl", "big", "flushed")


@pytest.fixture
def v10_lake(cluster):
    """A fresh database whose lake was created by pg_ducklake 1.0.0."""
    name = f"e2e_{uuid.uuid4().hex[:10]}"
    cluster.wait_ready()
    cluster.psql("postgres", f"CREATE DATABASE {name}")
    cluster.psql(name, "CREATE EXTENSION pg_ducklake VERSION '1.0.0'")
    yield Lake(cluster, name)
    cluster.psql("postgres", f"DROP DATABASE {name} WITH (FORCE)")


async def catalog_version(conn):
    return await conn.fetchval(
        "SELECT value FROM ducklake.ducklake_metadata WHERE key = 'version'"
    )


async def extversion(conn):
    return await conn.fetchval(
        "SELECT extversion FROM pg_extension WHERE extname = 'pg_ducklake'"
    )


async def inlined_system_columns(conn):
    """{inlined data table: its system (non-user) columns} for every inlined
    data table in the catalog."""
    rows = await conn.fetch(
        """
        SELECT it.table_name, array_agg(a.attname::text) AS columns
        FROM ducklake.ducklake_inlined_data_tables it
        JOIN pg_attribute a
          ON a.attrelid = format('ducklake.%I', it.table_name)::regclass
         AND a.attnum > 0 AND NOT a.attisdropped
        GROUP BY it.table_name
        """
    )
    return {
        r["table_name"]: set(r["columns"]) & (OLD_SYSTEM_COLUMNS | NEW_SYSTEM_COLUMNS)
        for r in rows
    }


async def snapshot_id(conn):
    return await conn.fetchval("SELECT max(snapshot_id) FROM ducklake.ducklake_snapshot")


async def table_rows(conn, table):
    return [tuple(r) for r in await conn.fetch(f"SELECT id, v FROM {table} ORDER BY id")]


async def all_rows(conn):
    return {table: await table_rows(conn, table) for table in TABLES}


async def time_travel_rows(conn, table, version):
    # A view pins the snapshot's column set for the extended protocol.
    view = f"{table}_at_{version}"
    await conn.execute(
        f"CREATE OR REPLACE VIEW {view} AS "
        f"SELECT * FROM ducklake.time_travel('{table}', {version})"
    )
    return [tuple(r) for r in await conn.fetch(f"SELECT id, v FROM {view} ORDER BY id")]


async def test_migrate_1_0_catalog_to_1_1(v10_lake):
    conn = await v10_lake.connect(inlining=INLINE_LIMIT)
    try:
        assert await extversion(conn) == "1.0.0"
        assert await catalog_version(conn) == "1.0"

        # -- the 1.0-format lake works under the current binary --------------
        for table in TABLES:
            await conn.execute(f"CREATE TABLE {table} (id int, v text) USING ducklake")

        await conn.execute("INSERT INTO inl VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        await conn.execute("INSERT INTO inl VALUES (4, 'd'), (5, 'e')")
        assert await active_file_counts(conn, "inl") == (0, 0)

        await conn.execute(
            "INSERT INTO big SELECT i, 'row' || i FROM generate_series(1, 50) AS i"
        )
        assert (await active_file_counts(conn, "big"))[0] >= 1

        await conn.execute("INSERT INTO flushed VALUES (1, 'x'), (2, 'y'), (3, 'z')")
        assert await active_file_counts(conn, "flushed") == (0, 0)

        v_inserted = await snapshot_id(conn)
        rows_inserted = await all_rows(conn)
        assert rows_inserted["inl"] == [(1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e")]
        assert len(rows_inserted["big"]) == 50

        for table in ("inl", "big"):
            await conn.execute(f"UPDATE {table} SET v = 'updated' WHERE id = 2")
            await conn.execute(f"DELETE FROM {table} WHERE id = 3")
        await conn.fetch("SELECT count(*) FROM ducklake.flush_inlined_data('flushed'::regclass)")
        assert (await active_file_counts(conn, "flushed"))[0] >= 1
        # inlined again on top of the flushed file
        await conn.execute("INSERT INTO flushed VALUES (4, 'w')")

        columns = await inlined_system_columns(conn)
        assert columns and all(c == OLD_SYSTEM_COLUMNS for c in columns.values())

        v_before = await snapshot_id(conn)
        rows_before = await all_rows(conn)
        assert rows_before["inl"] == [(1, "a"), (2, "updated"), (4, "d"), (5, "e")]
        assert len(rows_before["big"]) == 49
        assert rows_before["flushed"] == [(1, "x"), (2, "y"), (3, "z"), (4, "w")]
        files_before = {t: await active_file_counts(conn, t) for t in TABLES}

        # -- migrate ---------------------------------------------------------
        await conn.execute("ALTER EXTENSION pg_ducklake UPDATE TO '1.1.0'")

        assert await extversion(conn) == "1.1.0"
        assert await catalog_version(conn) == "1.1"
        assert await conn.fetchval(
            "SELECT to_regclass('ducklake.ducklake_view_column_tag') IS NOT NULL"
        )
        columns = await inlined_system_columns(conn)
        assert set(columns) >= {
            await conn.fetchval(
                "SELECT it.table_name FROM ducklake.ducklake_inlined_data_tables it "
                "JOIN ducklake.ducklake_table t USING (table_id) "
                "WHERE t.table_name = $1 AND t.end_snapshot IS NULL",
                table,
            )
            for table in ("inl", "flushed")
        }
        assert all(c == NEW_SYSTEM_COLUMNS for c in columns.values())

        assert await snapshot_id(conn) == v_before
        assert await all_rows(conn) == rows_before
        assert {t: await active_file_counts(conn, t) for t in TABLES} == files_before

        # -- the migrated lake keeps working ----------------------------------
        await conn.execute("INSERT INTO inl VALUES (6, 'f'), (7, 'g')")
        await conn.execute("UPDATE inl SET v = 'post' WHERE id = 1")
        await conn.execute("DELETE FROM inl WHERE id = 4")
        await conn.execute("INSERT INTO big VALUES (51, 'row51')")
        await conn.execute("UPDATE big SET v = 'post' WHERE id = 1")
        await conn.execute("DELETE FROM big WHERE id = 50")
        rows_after = {
            "inl": [(1, "post"), (2, "updated"), (5, "e"), (6, "f"), (7, "g")],
            "big": sorted(
                [(1, "post"), (51, "row51")]
                + [r for r in rows_before["big"] if r[0] not in (1, 50)]
            ),
            "flushed": rows_before["flushed"],
        }
        assert await all_rows(conn) == rows_after

        await conn.fetch("SELECT count(*) FROM ducklake.flush_inlined_data('inl'::regclass)")
        assert (await active_file_counts(conn, "inl"))[0] >= 1
        assert await all_rows(conn) == rows_after

        # -- time travel to pre-migration snapshots ---------------------------
        for table in TABLES:
            assert await time_travel_rows(conn, table, v_inserted) == rows_inserted[table]
            assert await time_travel_rows(conn, table, v_before) == rows_before[table]

        # -- a second update is a no-op ---------------------------------------
        v_after = await snapshot_id(conn)
        await conn.execute("ALTER EXTENSION pg_ducklake UPDATE TO '1.1.0'")
        assert await extversion(conn) == "1.1.0"
        assert await catalog_version(conn) == "1.1"
        assert await snapshot_id(conn) == v_after
        assert await all_rows(conn) == rows_after
    finally:
        await conn.close()

    # A fresh backend and an external DuckDB client see the same migrated lake.
    fresh = await v10_lake.connect()
    try:
        assert await all_rows(fresh) == rows_after
        assert await time_travel_rows(fresh, "inl", v_before) == rows_before["inl"]
    finally:
        await fresh.close()
    ddb = v10_lake.duckdb(read_only=True)
    try:
        for table in TABLES:
            assert (
                ddb.execute(f"SELECT id, v FROM lake.public.{table} ORDER BY id").fetchall()
                == rows_after[table]
            )
    finally:
        ddb.close()


async def snapshot_triggers(conn):
    rows = await conn.fetch(
        "SELECT pg_get_triggerdef(oid) AS def FROM pg_trigger "
        "WHERE tgrelid = 'ducklake.ducklake_snapshot'::regclass AND NOT tgisinternal"
    )
    return [r["def"] for r in rows]


async def test_update_defers_snapshot_trigger(v10_lake):
    """ALTER EXTENSION UPDATE replaces the snapshot trigger of an older catalog, which
    fires at the insert, with the one deferred to commit that mirrors external DDL."""
    conn = await v10_lake.connect()
    try:
        assert await snapshot_triggers(conn) == [
            "CREATE TRIGGER ducklake_snapshot_sync_trigger AFTER INSERT ON ducklake.ducklake_snapshot "
            "FOR EACH ROW EXECUTE FUNCTION ducklake._snapshot_trigger()"
        ]
        await conn.execute("CREATE TABLE before_update (a int) USING ducklake")
        await conn.execute("INSERT INTO before_update VALUES (1)")

        await conn.execute("ALTER EXTENSION pg_ducklake UPDATE")
        assert await snapshot_triggers(conn) == [
            "CREATE CONSTRAINT TRIGGER ducklake_snapshot_sync_trigger AFTER INSERT ON ducklake.ducklake_snapshot "
            "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN ((NOT ducklake._in_local_commit())) "
            "EXECUTE FUNCTION ducklake._snapshot_trigger()"
        ]
        await conn.execute("CREATE TABLE after_update (a int) USING ducklake")
        await conn.execute("INSERT INTO before_update VALUES (2)")
        assert await conn.fetchval("SELECT count(*) FROM before_update") == 2

        ddb = v10_lake.duckdb()
        try:
            ddb.execute("CREATE TABLE lake.public.external (a INTEGER)")
            ddb.execute("DROP TABLE lake.public.before_update")
        finally:
            ddb.close()
        assert await conn.fetchval("SELECT to_regclass('public.external') IS NOT NULL")
        assert await conn.fetchval("SELECT to_regclass('public.before_update') IS NULL")
    finally:
        await conn.close()
