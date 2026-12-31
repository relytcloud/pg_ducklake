# Interop with an external duckdb process attached to the same DuckLake
# catalog via ATTACH 'ducklake:postgres:...' (the README's "access your data
# with DuckDB" path). s3 read path: test_s3.py::test_duckdb_client_reads_s3_lake.

import asyncio
import os

import asyncpg
import duckdb
import psycopg
import pytest

from conftest import Lake


@pytest.fixture
def local_lake(cluster, db):
    return Lake(cluster, db)


@pytest.fixture
async def pg(local_lake):
    c = await local_lake.connect()
    try:
        yield c
    finally:
        await c.close()


async def wait_for_backend_lock(conn, pid, task, timeout=10):
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if task.done():
            await task
            raise AssertionError("statement completed before reaching the test lock")
        waiting = await conn.fetchval(
            "SELECT wait_event_type = 'Lock' FROM pg_stat_activity WHERE pid = $1",
            pid,
        )
        if waiting:
            return
        await asyncio.sleep(0.01)
    raise TimeoutError(f"backend {pid} did not wait on a lock")


async def test_duckdb_reads_pg_writes(local_lake, pg):
    await pg.execute(
        "CREATE TABLE t (id int, name text, val double precision) USING ducklake"
    )
    await pg.execute(
        "INSERT INTO t VALUES (1, 'alice', 1.5), (2, 'bob', NULL)"
    )

    ddb = local_lake.duckdb(read_only=True)
    try:
        rows = ddb.execute(
            "SELECT id, name, val FROM lake.public.t ORDER BY id"
        ).fetchall()
        assert rows == [(1, "alice", 1.5), (2, "bob", None)]
        # aggregation pushes through duckdb's own engine over the same files
        assert ddb.execute(
            "SELECT count(*) FROM lake.public.t"
        ).fetchone() == (2,)
    finally:
        ddb.close()


async def test_duckdb_reads_inlined_insert_stats(local_lake, pg):
    await pg.execute("CALL ducklake.set_option('data_inlining_row_limit', 0)")
    await pg.execute(
        "CREATE TABLE stats_t (id int, f real, d double precision) USING ducklake"
    )
    await pg.execute(
        "INSERT INTO stats_t SELECT g, g::real, g::double precision "
        "FROM generate_series(1, 200) AS g"
    )
    await pg.execute("CALL ducklake.set_option('data_inlining_row_limit', 100)")

    # A fresh external reader must not prune the inlined rows using the older
    # parquet bounds.
    await pg.execute("INSERT INTO stats_t VALUES (1000, 1000, 1000)")
    await pg.execute("INSERT INTO stats_t VALUES (NULL, NULL, NULL)")
    await pg.execute("INSERT INTO stats_t VALUES (1001, 'NaN', 'NaN')")
    await pg.execute("INSERT INTO stats_t VALUES (1002, 'Infinity', '-Infinity')")

    ddb = local_lake.duckdb(read_only=True)
    try:
        assert ddb.execute(
            "SELECT count(*) FROM lake.public.stats_t WHERE id = 1000"
        ).fetchone() == (1,)
        assert ddb.execute(
            "SELECT count(*) FROM lake.public.stats_t WHERE f = 1000"
        ).fetchone() == (1,)
        assert ddb.execute(
            "SELECT count(*) FROM lake.public.stats_t WHERE d = 1000"
        ).fetchone() == (1,)
        assert ddb.execute(
            "SELECT count(*) FROM lake.public.stats_t WHERE id IS NULL"
        ).fetchone() == (1,)
        assert ddb.execute(
            "SELECT count(*) FROM lake.public.stats_t WHERE isnan(f) AND isnan(d)"
        ).fetchone() == (1,)
        assert ddb.execute(
            "SELECT count(*) FROM lake.public.stats_t WHERE isinf(f) AND isinf(d)"
        ).fetchone() == (1,)
    finally:
        ddb.close()


async def test_duckdb_reads_staged_copy_stats(local_lake, pg):
    await pg.execute("CALL ducklake.set_option('data_inlining_row_limit', 0)")
    await pg.execute(
        "CREATE TABLE copy_stats (id int, dropped_col int, v int) USING ducklake"
    )
    await pg.execute(
        "INSERT INTO copy_stats SELECT g, g, g FROM generate_series(1, 200) AS g"
    )
    await pg.execute("ALTER TABLE copy_stats DROP COLUMN dropped_col")
    await pg.execute("CALL ducklake.set_option('data_inlining_row_limit', 100)")
    await pg.execute("CREATE TEMP TABLE copy_stats_stage (id int, v int)")
    await pg.copy_records_to_table("copy_stats_stage", records=[(1000, 2000)])
    await pg.execute("INSERT INTO copy_stats (id, v) SELECT id, v FROM copy_stats_stage")

    await pg.execute("CALL ducklake.set_option('data_inlining_row_limit', 0)")
    await pg.execute("CREATE TABLE copy_nested (id int, v int[]) USING ducklake")
    await pg.execute(
        "INSERT INTO copy_nested SELECT g, ARRAY[g, g + 1] "
        "FROM generate_series(1, 200) AS g"
    )
    await pg.execute("CALL ducklake.set_option('data_inlining_row_limit', 100)")
    await pg.execute("CREATE TEMP TABLE copy_nested_stage (id int, v int[])")
    await pg.copy_records_to_table("copy_nested_stage", records=[(1000, [1000, 2000])])
    await pg.execute("INSERT INTO copy_nested SELECT * FROM copy_nested_stage")

    ddb = local_lake.duckdb(read_only=True)
    try:
        assert ddb.execute(
            "SELECT id, v FROM lake.public.copy_stats WHERE id = 1000"
        ).fetchall() == [(1000, 2000)]
        assert ddb.execute(
            "SELECT id, v FROM lake.public.copy_nested WHERE id = 1000"
        ).fetchall() == [(1000, [1000, 2000])]
        # Descendant stats, through the external process's PostgreSQL attachment.
        password = os.environ.get("PGPASSWORD")
        password_option = f" password={password}" if password else ""
        ddb.execute(
            f"ATTACH 'host={local_lake.cluster.host} "
            f"port={local_lake.cluster.port} dbname={local_lake.dbname} "
            f"user=postgres{password_option}' AS catalog "
            "(TYPE postgres, READ_ONLY)"
        )
        assert ddb.execute(
            "SELECT s.min_value, s.max_value, s.contains_null "
            "FROM catalog.ducklake.ducklake_table_column_stats s "
            "JOIN catalog.ducklake.ducklake_table t USING (table_id) "
            "JOIN catalog.ducklake.ducklake_column c USING (table_id, column_id) "
            "WHERE t.table_name = 'copy_nested' AND t.end_snapshot IS NULL "
            "AND c.end_snapshot IS NULL AND c.parent_column IS NOT NULL"
        ).fetchall() == [("1", "2000", False)]
    finally:
        ddb.close()


async def test_explicit_transaction_insert_commits_one_snapshot(local_lake, pg):
    await pg.execute("CALL ducklake.set_option('data_inlining_row_limit', 100)")
    await pg.execute("CREATE TABLE explicit_batch (id int) USING ducklake")
    snapshot_before = await pg.fetchval(
        "SELECT max(snapshot_id) FROM ducklake.ducklake_snapshot"
    )

    await pg.execute("BEGIN")
    await pg.execute("INSERT INTO explicit_batch VALUES (1)")
    await pg.execute("INSERT INTO explicit_batch VALUES (2), (3)")
    assert await pg.fetchval("SELECT count(*) FROM explicit_batch") == 3
    await pg.execute("COMMIT")

    assert await pg.fetchval(
        "SELECT max(snapshot_id) FROM ducklake.ducklake_snapshot"
    ) == snapshot_before + 1
    ddb = local_lake.duckdb(read_only=True)
    try:
        assert ddb.execute(
            "SELECT id FROM lake.public.explicit_batch ORDER BY id"
        ).fetchall() == [(1,), (2,), (3,)]
    finally:
        ddb.close()


async def test_parameterized_unnest_insert(local_lake, pg):
    await pg.execute("CALL ducklake.set_option('data_inlining_row_limit', 100)")
    await pg.execute("CREATE TABLE unnest_param (id int) USING ducklake")
    statement = await pg.prepare(
        "INSERT INTO unnest_param SELECT UNNEST($1::int[])"
    )
    await statement.fetch([1])
    await statement.fetch([2])

    await pg.execute("BEGIN")
    await statement.fetch([3])
    await pg.execute("ROLLBACK")
    await pg.execute("BEGIN")
    await statement.fetch([4, 5])
    await pg.execute("COMMIT")

    assert await pg.fetchval(
        "SELECT array_agg(id ORDER BY id) FROM unnest_param"
    ) == [1, 2, 4, 5]


async def test_copy_from_is_rejected_before_consuming(local_lake, pg):
    await pg.execute("CREATE TABLE copy_tx (id int) USING ducklake")
    connection = await psycopg.AsyncConnection.connect(
        host=local_lake.cluster.host,
        port=local_lake.cluster.port,
        dbname=local_lake.dbname,
        user="postgres",
        password=os.environ.get("PGPASSWORD"),
    )
    await connection.set_autocommit(True)

    async def assert_rejected_before_source():
        source_started = False
        with pytest.raises(
            psycopg.errors.FeatureNotSupported,
            match="COPY FROM is not supported for DuckLake table",
        ) as excinfo:
            async with connection.cursor().copy("COPY copy_tx FROM STDIN") as copy:
                source_started = True
                await copy.write(b"1\n")
        assert not source_started
        assert "temporary table" in excinfo.value.diag.message_hint

    try:
        await assert_rejected_before_source()
        await connection.execute("BEGIN")
        await assert_rejected_before_source()
        await connection.execute("ROLLBACK")
    finally:
        await connection.close()
    assert await pg.fetchval("SELECT count(*) FROM copy_tx") == 0


async def test_external_append_wins_before_pending_insert(local_lake, pg):
    await pg.execute("CALL ducklake.set_option('data_inlining_row_limit', 100)")
    await pg.execute(
        "CREATE TABLE external_claim (id int, writer text) USING ducklake"
    )

    advisory_key = 724_913_558
    await pg.execute(
        f"""
        CREATE FUNCTION public.block_snapshot_claim() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
          IF current_setting('application_name') = 'external_claim_loser' THEN
            PERFORM pg_advisory_xact_lock({advisory_key});
          END IF;
          RETURN NEW;
        END
        $$;
        CREATE TRIGGER block_snapshot_claim
        BEFORE INSERT ON ducklake.ducklake_snapshot
        FOR EACH ROW EXECUTE FUNCTION public.block_snapshot_claim();
        """
    )

    blocker = await local_lake.connect()
    loser = await local_lake.connect(
        server_settings={"application_name": "external_claim_loser"}
    )
    loser_task = None
    ddb = None
    try:
        await blocker.fetchval("SELECT pg_advisory_lock($1)", advisory_key)
        loser_pid = await loser.fetchval("SELECT pg_backend_pid()")
        loser_task = asyncio.create_task(
            loser.execute(
                "INSERT INTO external_claim VALUES "
                "(10, 'pg'), (11, 'pg')"
            )
        )
        await wait_for_backend_lock(pg, loser_pid, loser_task)

        ddb = local_lake.duckdb()
        ddb.execute("INSERT INTO lake.public.external_claim VALUES (20, 'external')")

        assert await blocker.fetchval(
            "SELECT pg_advisory_unlock($1)", advisory_key
        )
        await loser_task
    finally:
        await blocker.execute("SELECT pg_advisory_unlock_all()")
        if loser_task is not None and not loser_task.done():
            loser_task.cancel()
            await asyncio.gather(loser_task, return_exceptions=True)
        if ddb is not None:
            ddb.close()
        await blocker.close()
        await loser.close()

    assert [
        tuple(row)
        for row in await pg.fetch(
            "SELECT id, writer FROM external_claim ORDER BY id"
        )
    ] == [(10, "pg"), (11, "pg"), (20, "external")]
    assert tuple(
        await pg.fetchrow(
            "SELECT ts.record_count, ts.next_row_id "
            "FROM ducklake.ducklake_table_stats ts "
            "JOIN ducklake.ducklake_table t USING (table_id) "
            "WHERE t.table_name = 'external_claim' AND t.end_snapshot IS NULL"
        )
    ) == (3, 3)


@pytest.mark.parametrize(
    ("change", "external_sql", "conflict"),
    [
        (
            "alter",
            "ALTER TABLE lake.public.{table} ADD COLUMN added INTEGER",
            "another transaction has altered it",
        ),
        (
            "delete",
            "DELETE FROM lake.public.{table} WHERE id = 1",
            "another transaction has deleted inlined data from it",
        ),
        ("drop", "DROP TABLE lake.public.{table}", None),
    ],
)
async def test_external_table_change_conflicts_with_pending_insert(
    local_lake, pg, change, external_sql, conflict
):
    table = f"external_{change}_race"
    await pg.execute("CALL ducklake.set_option('data_inlining_row_limit', 100)")
    await pg.execute(f"CREATE TABLE {table} (id int) USING ducklake")
    await pg.execute(f"INSERT INTO {table} VALUES (1)")

    advisory_key = {"alter": 724_913_559, "delete": 724_913_560, "drop": 724_913_561}[
        change
    ]
    application_name = f"external_{change}_loser"
    await pg.execute(
        f"""
        CREATE FUNCTION public.block_{change}_snapshot_claim() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
          IF current_setting('application_name') = '{application_name}' THEN
            PERFORM pg_advisory_xact_lock({advisory_key});
          END IF;
          RETURN NEW;
        END
        $$;
        CREATE TRIGGER block_{change}_snapshot_claim
        BEFORE INSERT ON ducklake.ducklake_snapshot
        FOR EACH ROW EXECUTE FUNCTION public.block_{change}_snapshot_claim();
        """
    )

    blocker = await local_lake.connect()
    loser = await local_lake.connect(
        server_settings={"application_name": application_name}
    )
    loser_task = None
    ddb = None
    try:
        await blocker.fetchval("SELECT pg_advisory_lock($1)", advisory_key)
        loser_pid = await loser.fetchval("SELECT pg_backend_pid()")
        loser_task = asyncio.create_task(
            loser.execute(f"INSERT INTO {table} VALUES (10)")
        )
        await wait_for_backend_lock(pg, loser_pid, loser_task)

        ddb = local_lake.duckdb()
        if change == "drop":
            # Mirroring the drop needs the lock on the table that the pending append holds: the
            # drop gives up instead of keeping its snapshot, and every other commit, waiting.
            with pytest.raises(duckdb.Error, match="lock timeout"):
                ddb.execute(external_sql.format(table=table))
            assert await blocker.fetchval(
                "SELECT pg_advisory_unlock($1)", advisory_key
            )
            await loser_task
            assert await pg.fetchval(f"SELECT count(*) FROM {table}") == 2
            return
        ddb.execute(external_sql.format(table=table))
        assert await blocker.fetchval(
            "SELECT pg_advisory_unlock($1)", advisory_key
        )
        with pytest.raises(asyncpg.SerializationError, match=conflict):
            await loser_task
    finally:
        await blocker.execute("SELECT pg_advisory_unlock_all()")
        if loser_task is not None and not loser_task.done():
            loser_task.cancel()
            await asyncio.gather(loser_task, return_exceptions=True)
        if ddb is not None:
            ddb.close()
        await blocker.close()
        await loser.close()

    if change == "delete":
        assert await pg.fetchval(f"SELECT count(*) FROM {table}") == 0


async def test_duckdb_writes_pg_reads(local_lake, pg):
    if os.environ.get("E2E_PG_HOST"):
        pytest.skip(
            "external duckdb client writes parquet to the lake's local data "
            "path, which lives inside the container and is not shared with the "
            "host running this client; s3 storage (shared bucket) is the write "
            "interop path under external-cluster mode"
        )
    await pg.execute("CREATE TABLE t (id int, name text) USING ducklake")
    await pg.execute("INSERT INTO t VALUES (1, 'from_pg')")

    ddb = local_lake.duckdb()
    try:
        ddb.execute("INSERT INTO lake.public.t VALUES (2, 'from_duckdb')")
        ddb.execute("INSERT INTO lake.public.t VALUES (3, 'doomed')")
        ddb.execute("UPDATE lake.public.t SET name = 'updated' WHERE id = 1")
        ddb.execute("DELETE FROM lake.public.t WHERE id = 3")
    finally:
        ddb.close()

    rows = await pg.fetch("SELECT id, name FROM t ORDER BY id")
    assert [tuple(r) for r in rows] == [(1, "updated"), (2, "from_duckdb")]


async def test_schema_changes_visible_to_duckdb(local_lake, pg):
    await pg.execute("CREATE TABLE t (id int) USING ducklake")
    await pg.execute("INSERT INTO t VALUES (1)")
    await pg.execute("ALTER TABLE t ADD COLUMN tag text")
    await pg.execute("INSERT INTO t VALUES (2, 'y')")

    # a fresh attach sees the evolved schema
    ddb = local_lake.duckdb(read_only=True)
    try:
        rows = ddb.execute(
            "SELECT id, tag FROM lake.public.t ORDER BY id"
        ).fetchall()
        assert rows == [(1, None), (2, "y")]
    finally:
        ddb.close()


async def test_duckdb_time_travel_at_version(local_lake, pg):
    await pg.execute("CREATE TABLE t (id int) USING ducklake")
    v0 = await pg.fetchval(
        "SELECT max(snapshot_id) FROM ducklake.ducklake_snapshot"
    )
    await pg.execute("INSERT INTO t VALUES (1)")
    await pg.execute("INSERT INTO t VALUES (2)")

    ddb = local_lake.duckdb(read_only=True)
    try:
        rows = ddb.execute(
            f"SELECT id FROM lake.public.t AT (VERSION => {v0 + 1}) ORDER BY id"
        ).fetchall()
        assert rows == [(1,)]
        rows = ddb.execute(
            "SELECT id FROM lake.public.t ORDER BY id"
        ).fetchall()
        assert rows == [(1,), (2,)]
    finally:
        ddb.close()


async def test_concurrent_pg_and_duckdb_readers(local_lake, pg):
    """Both clients read the lake at the same time with consistent
    results; writes from PG become visible to an already-attached duckdb
    client on its next query (snapshot metadata is re-read per query)."""
    await pg.execute("CREATE TABLE t (id int) USING ducklake")
    await pg.execute("INSERT INTO t SELECT g FROM generate_series(1, 10) AS g(g)")

    ddb = local_lake.duckdb(read_only=True)
    try:
        assert ddb.execute("SELECT count(*) FROM lake.public.t").fetchone() == (10,)
        await pg.execute("INSERT INTO t VALUES (11)")
        assert await pg.fetchval("SELECT count(*) FROM t") == 11
        assert ddb.execute("SELECT count(*) FROM lake.public.t").fetchone() == (11,)
    finally:
        ddb.close()


async def test_duckdb_filters_over_inlined_insert_stats(local_lake, pg):
    # Table-level min/max persisted after an inlined insert must cover
    # its rows; duckdb trusts them to fold filters that look provably false.
    await pg.execute("CALL ducklake.set_option('data_inlining_row_limit', 100)")
    await pg.execute("CREATE TABLE t (id int) USING ducklake")
    await pg.execute("INSERT INTO t VALUES (1), (2)")
    await pg.execute("INSERT INTO t SELECT i FROM generate_series(1000, 1199) i")
    await pg.execute("CALL ducklake.set_option('data_inlining_row_limit', 0)")

    ddb = local_lake.duckdb(read_only=True)
    try:
        assert ddb.execute(
            "SELECT count(*) FROM lake.public.t WHERE id < 500"
        ).fetchone() == (2,)
    finally:
        ddb.close()


async def mirrored_tables(pg, schema="public"):
    """The DuckLake tables of `schema` in pg_class."""
    rows = await pg.fetch(
        """
        SELECT c.relname FROM pg_class c JOIN pg_am a ON a.oid = c.relam
        WHERE c.relnamespace = to_regnamespace($1) AND a.amname = 'ducklake' ORDER BY 1
        """,
        schema,
    )
    return [r["relname"] for r in rows]


async def mirrored_columns(pg, table):
    rows = await pg.fetch(
        """
        SELECT attname, format_type(atttypid, atttypmod) AS type FROM pg_attribute
        WHERE attrelid = $1::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum
        """,
        table,
    )
    return [(r["attname"], r["type"]) for r in rows]


async def sorted_index(pg, table):
    return await pg.fetchval(
        """
        SELECT pg_get_indexdef(i.indexrelid)
        FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_am a ON a.oid = c.relam
        WHERE i.indrelid = $1::regclass AND a.amname = 'ducklake_sorted'
        """,
        table,
    )


async def test_external_ddl_is_mirrored(local_lake, pg):
    """Tables and sort keys an external DuckDB client creates and drops follow in pg_class
    when the client commits."""
    ddb = local_lake.duckdb()
    try:
        # A new lake has no schema "public" until a table is created in it.
        ddb.execute("CREATE SCHEMA IF NOT EXISTS lake.public")
        ddb.execute('CREATE TABLE lake.public.ext ("MixedCase" INTEGER, plain VARCHAR NOT NULL)')
        assert await mirrored_tables(pg) == ["ext"]
        assert await mirrored_columns(pg, "public.ext") == [("MixedCase", "integer"), ("plain", "text")]
        assert await pg.fetchval(
            "SELECT attnotnull FROM pg_attribute WHERE attrelid = 'ext'::regclass AND attname = 'plain'"
        )

        ddb.execute("INSERT INTO lake.public.ext VALUES (1, 'one')")
        assert [tuple(r) for r in await pg.fetch("SELECT * FROM ext")] == [(1, "one")]
        await pg.execute("INSERT INTO ext VALUES (2, 'two')")
        assert ddb.execute("SELECT count(*) FROM lake.public.ext").fetchone() == (2,)

        ddb.execute("ALTER TABLE lake.public.ext SET SORTED BY (mixedcase DESC, plain)")
        assert await sorted_index(pg, "public.ext") == (
            'CREATE INDEX "ext_MixedCase_plain_idx" ON public.ext USING ducklake_sorted '
            '("MixedCase" DESC NULLS LAST, plain)'
        )
        ddb.execute("ALTER TABLE lake.public.ext RESET SORTED BY")
        assert await sorted_index(pg, "public.ext") is None

        ddb.execute("CREATE SCHEMA lake.ext_schema")
        assert not await pg.fetchval("SELECT to_regnamespace('ext_schema') IS NOT NULL")
        ddb.execute("CREATE TABLE lake.ext_schema.t (a BIGINT)")
        assert await mirrored_tables(pg, "ext_schema") == ["t"]

        ddb.execute("DROP TABLE lake.public.ext")
        assert await mirrored_tables(pg) == []
    finally:
        ddb.close()


async def test_external_rename_is_mirrored_as_drop_and_create(local_lake, pg):
    await pg.execute("CREATE TABLE before_rename (a int) USING ducklake")
    ddb = local_lake.duckdb()
    try:
        ddb.execute("ALTER TABLE lake.public.before_rename RENAME TO after_rename")
    finally:
        ddb.close()
    assert await mirrored_tables(pg) == ["after_rename"]


@pytest.mark.xfail(
    strict=True,
    reason="the reverse sync mirrors tables and sort keys only: a column an external client adds, drops or "
    "renames leaves the columns in pg_attribute as they were",
)
async def test_external_column_changes_are_mirrored(local_lake, pg):
    await pg.execute("CREATE TABLE cols (a int, b text, c int) USING ducklake")
    ddb = local_lake.duckdb()
    try:
        ddb.execute("ALTER TABLE lake.public.cols ADD COLUMN d DOUBLE")
        ddb.execute("ALTER TABLE lake.public.cols DROP COLUMN b")
        ddb.execute("ALTER TABLE lake.public.cols RENAME COLUMN c TO renamed")
    finally:
        ddb.close()
    assert await mirrored_columns(pg, "public.cols") == [
        ("a", "integer"),
        ("renamed", "integer"),
        ("d", "double precision"),
    ]


async def test_external_transaction_is_mirrored_at_commit(local_lake, pg):
    """Several DDL statements of one external transaction are mirrored together, and only
    once it commits."""
    await pg.execute("CREATE TABLE dropped (a int) USING ducklake")
    await pg.execute("CREATE TABLE replaced (a int) USING ducklake")
    await pg.execute("CREATE TABLE kept (a int) USING ducklake")
    ddb = local_lake.duckdb()
    try:
        ddb.execute("BEGIN")
        ddb.execute("CREATE TABLE lake.public.created (a INTEGER, b VARCHAR)")
        ddb.execute("ALTER TABLE lake.public.created SET SORTED BY (b)")
        ddb.execute("CREATE TABLE lake.public.created_and_dropped (a INTEGER)")
        ddb.execute("DROP TABLE lake.public.created_and_dropped")
        ddb.execute("DROP TABLE lake.public.dropped")
        ddb.execute("DROP TABLE lake.public.replaced")
        ddb.execute("CREATE TABLE lake.public.replaced (other VARCHAR)")
        assert await mirrored_tables(pg) == ["dropped", "kept", "replaced"]
        ddb.execute("COMMIT")
        assert await mirrored_tables(pg) == ["created", "kept", "replaced"]
        assert await mirrored_columns(pg, "public.replaced") == [("other", "text")]
        assert await sorted_index(pg, "public.created") == (
            "CREATE INDEX created_b_idx ON public.created USING ducklake_sorted (b)"
        )

        ddb.execute("BEGIN")
        ddb.execute("CREATE TABLE lake.public.rolled_back (a INTEGER)")
        ddb.execute("DROP TABLE lake.public.kept")
        ddb.execute("ROLLBACK")
        assert await mirrored_tables(pg) == ["created", "kept", "replaced"]
    finally:
        ddb.close()
    assert await pg.fetchval("SELECT count(*) FROM replaced") == 0


async def test_concurrent_external_ddl_is_mirrored(local_lake, pg):
    """Of two external transactions that commit at the same snapshot, DuckLake retries the
    second: its table is mirrored when the tables differ, and nothing when they collide."""
    await pg.execute("CREATE TABLE base (a int) USING ducklake")
    first, second = local_lake.duckdb(), local_lake.duckdb()
    try:
        for name in ("one", "same"):
            first.execute("BEGIN")
            second.execute("BEGIN")
            first.execute(f"CREATE TABLE lake.public.{name} (a INTEGER)")
            second.execute(
                f"CREATE TABLE lake.public.{'two' if name == 'one' else name} (b VARCHAR)"
            )
            first.execute("COMMIT")
            if name == "one":
                second.execute("COMMIT")
            else:
                with pytest.raises(duckdb.Error, match="same"):
                    second.execute("COMMIT")
    finally:
        first.close()
        second.close()
    assert await mirrored_tables(pg) == ["base", "one", "same", "two"]
    assert await mirrored_columns(pg, "public.same") == [("a", "integer")]


async def test_external_ddl_not_mirrored_with_metadata_sync_off(local_lake, pg):
    await pg.execute("CREATE TABLE base (a int) USING ducklake")
    await pg.execute(
        f"ALTER DATABASE {local_lake.dbname} SET ducklake.enable_metadata_sync = off"
    )
    ddb = local_lake.duckdb()
    try:
        ddb.execute("CREATE TABLE lake.public.unmirrored (a INTEGER)")
        ddb.execute("DROP TABLE lake.public.base")
    finally:
        ddb.close()
    assert await mirrored_tables(pg) == ["base"]


async def test_external_commit_fails_when_mirroring_fails(local_lake, pg):
    """The sync runs in the client's commit as the client's role: what PostgreSQL refuses
    fails the commit, and DuckLake keeps its state too."""
    await pg.execute("CREATE TABLE depended_on (a int) USING ducklake")
    await pg.execute("CREATE VIEW dependent AS SELECT * FROM depended_on")
    await pg.execute("CREATE ROLE ext_client LOGIN IN ROLE ducklake_superuser")
    ddb = local_lake.duckdb()
    try:
        with pytest.raises(duckdb.Error, match="other objects depend on it"):
            ddb.execute("DROP TABLE lake.public.depended_on")
        assert ddb.execute("SELECT count(*) FROM lake.public.depended_on").fetchone() == (0,)
    finally:
        ddb.close()

    ddb = local_lake.duckdb(user="ext_client")
    try:
        with pytest.raises(duckdb.Error, match="permission denied for schema public"):
            ddb.execute("CREATE TABLE lake.public.mine (a INTEGER)")
        with pytest.raises(duckdb.Error, match="must be owner of table depended_on"):
            ddb.execute("DROP TABLE lake.public.depended_on")
        await pg.execute("GRANT CREATE ON SCHEMA public TO ext_client")
        ddb.execute("CREATE TABLE lake.public.mine (a INTEGER)")
        ddb.execute("DROP TABLE lake.public.mine")
        ddb.execute("CREATE TABLE lake.public.mine (a INTEGER)")
    finally:
        ddb.close()
    assert await mirrored_tables(pg) == ["depended_on", "mine"]
    assert await pg.fetchval(
        "SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = 'mine'::regclass"
    ) == "ext_client"
    await pg.execute("DROP OWNED BY ext_client")
    await pg.execute("DROP ROLE ext_client")


async def test_external_table_does_not_touch_a_table_of_its_name(local_lake, pg):
    """A PostgreSQL table that is not a DuckLake table keeps the name: the external table
    is not mirrored, and its commit succeeds."""
    await pg.execute("CREATE TABLE base (a int) USING ducklake")
    await pg.execute("CREATE TABLE taken (kept int)")
    await pg.execute("INSERT INTO taken VALUES (1)")
    ddb = local_lake.duckdb()
    try:
        ddb.execute("CREATE TABLE lake.public.taken (a VARCHAR)")
        ddb.execute("ALTER TABLE lake.public.taken SET SORTED BY (a)")
        ddb.execute("DROP TABLE lake.public.taken")
    finally:
        ddb.close()
    assert [tuple(r) for r in await pg.fetch("SELECT * FROM taken")] == [(1,)]
