# What a lost backend and a lost DuckDB worker mean for the server, the other
# sessions, transactions and data. Runs on its own cluster: a process killed
# with a signal makes the postmaster terminate every session and reinitialize.
#
# Processes are parked at known points before a fault is injected:
#   - a scan of a PostgreSQL table whose row security policy waits for an
#     advisory lock holds a backend inside a request of the worker;
#   - a lock on ducklake.ducklake_snapshot holds a COMMIT while the backend
#     writes DuckLake's metadata for the worker;
#   - a synchronous standby that does not exist holds a COMMIT after its commit
#     record is flushed;
#   - a lock on ducklake.ducklake_metadata holds a worker while it starts.

import asyncio
import os
import shutil
import signal
import time
from pathlib import Path

import asyncpg
import pytest

from conftest import PgCluster

pytestmark = pytest.mark.timeout(180)

WAIT = 60  # upper bound of every wait; a wait that reaches it fails the test
ROWS = 60000
BATCH = 5000  # rows of one uncommitted write; inlining is off, so one data file
CURSOR_ROWS = 3 * ROWS  # more 2048-row chunks than the arena has pages

WORKER = "pg_ducklake duckdb worker"
WORKER_EXITED_RUNNING = "duckdb worker exited while the query was running"
WORKER_EXITED_WAITING = "duckdb worker exited before accepting the query"
TRANSACTION_LOST = "the duckdb worker no longer holds this transaction"
COMMIT_FAILED = "pg_ducklake commit hook failed to commit DuckDB"
WORKER_EXITED = "57P01"  # retry the statement
RETRY_TRANSACTION = "40001"
CONNECTION_LOST = (
    asyncpg.PostgresConnectionError,
    asyncpg.InterfaceError,
    asyncpg.AdminShutdownError,
    OSError,
)

SETUP = [
    "CREATE EXTENSION pg_ducklake",
    "CALL ducklake.set_option('data_inlining_row_limit', 0)",
    "CREATE TABLE lake (i int, s text) USING ducklake",
    f"INSERT INTO lake SELECT g, repeat('l', 100) FROM generate_series(1, {ROWS}) g",
    "CREATE TABLE heap_log (tag text)",
    "CREATE TABLE gate (i int, s text)",
    f"INSERT INTO gate SELECT g, repeat('g', 100) FROM generate_series(1, {ROWS}) g",
    f"""CREATE FUNCTION gate_wait(i int) RETURNS bool LANGUAGE plpgsql AS $$
        BEGIN
            IF i = {ROWS // 2} THEN
                PERFORM pg_advisory_lock_shared(current_setting('wf.gate')::int);
                PERFORM pg_advisory_unlock_shared(current_setting('wf.gate')::int);
            END IF;
            RETURN true;
        END $$""",
    "ALTER TABLE gate ENABLE ROW LEVEL SECURITY",
    "CREATE POLICY gate_policy ON gate USING (gate_wait(i))",
    """DO $$ BEGIN
           IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'wf_scanner') THEN
               CREATE USER wf_scanner IN ROLE ducklake_reader;
           END IF;
       END $$""",
    "GRANT ALL ON ALL TABLES IN SCHEMA ducklake TO wf_scanner",
    "GRANT ALL ON ALL SEQUENCES IN SCHEMA ducklake TO wf_scanner",
    "GRANT SELECT ON lake, gate TO wf_scanner",
]

SCAN = "SELECT count(*) FROM gate g, lake l WHERE l.i = 1"
BUSY = "SELECT count(*) FROM lake a, lake b, lake c WHERE (a.i + b.i + c.i) % 7 = 3"
# Reads the data files of the rows the setup committed.
INTACT = "SELECT count(DISTINCT i) FROM lake WHERE length(s) = 100"
CURSOR = "DECLARE c CURSOR FOR SELECT l.i, l.s FROM lake l, (VALUES (1), (2), (3)) v(x)"


async def until(probe, what, timeout=WAIT):
    """Polls an async probe until it returns something true."""
    deadline = time.monotonic() + timeout
    while True:
        value = await probe()
        if value:
            return value
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        await asyncio.sleep(0.02)


def alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


async def until_dead(pid, what):
    async def dead():
        return not alive(pid)

    await until(dead, f"{what} (pid {pid}) to exit")


async def fails(awaitable, sqlstate, message):
    with pytest.raises(asyncpg.PostgresError) as error:
        await asyncio.wait_for(awaitable, WAIT)
    assert (error.value.sqlstate, message in str(error.value)) == (sqlstate, True), (
        error.value.sqlstate,
        str(error.value),
    )


async def loses_connection(awaitable):
    with pytest.raises(CONNECTION_LOST):
        await asyncio.wait_for(awaitable, WAIT)


async def still_running(task):
    """A parked statement has not ended by itself."""
    done, _ = await asyncio.wait([task], timeout=0.5)
    assert not done, task


def attach_name(pid):
    """The DuckLake attach the worker keeps for a backend."""
    digits = "0123456789abcdefghijklmnopqrstuvwxyz"
    name = ""
    for _ in range(6):
        name = digits[pid % 36] + name
        pid //= 36
    return "pgdl" + name


class Site:
    """One database of the failure cluster and the connections of a test."""

    def __init__(self, pg, db):
        self.pg = pg
        self.db = db
        self.conns = []
        self.frozen = []

    async def connect(self, db=None, user="postgres"):
        conn = await asyncpg.connect(
            host=self.pg.host, port=self.pg.port, user=user, database=db or self.db
        )
        self.conns.append(conn)
        return conn

    async def reconnect(self):
        """A connection once the server accepts them again."""
        deadline = time.monotonic() + WAIT
        while True:
            try:
                return await self.connect()
            except (asyncpg.PostgresError, OSError):
                assert time.monotonic() < deadline, "the server did not come back"
                await asyncio.sleep(0.02)

    def psql(self, *statements, db=None):
        return self.pg.psql(db or self.db, *statements)

    def duckdb(self, sql):
        """Rows of a DuckDB query run by the worker, as text."""
        out = self.psql(f"SELECT * FROM ducklake.query($wf${sql}$wf$)")
        return [line for line in out.splitlines() if line]

    def attaches(self):
        return set(
            self.duckdb(
                "SELECT database_name FROM duckdb_databases() WHERE database_name LIKE 'pgdl%'"
            )
        )

    def log(self):
        return self.pg.log_path.read_text()

    def crash_restarts(self):
        return self.log().count("all server processes terminated; reinitializing")

    def postmaster_pid(self):
        return int((self.pg.pgdata / "postmaster.pid").read_text().split()[0])

    def data_files(self):
        return {str(p) for p in (self.pg.pgdata / "pg_ducklake").rglob("*.parquet")}

    def freeze(self, pid):
        os.kill(pid, signal.SIGSTOP)
        self.frozen.append(pid)

    def thaw(self):
        while self.frozen:
            try:
                os.kill(self.frozen.pop(), signal.SIGCONT)
            except ProcessLookupError:
                pass

    async def close(self):
        self.thaw()
        for conn in self.conns:
            conn.terminate()


async def pid_of(conn):
    return await conn.fetchval("SELECT pg_backend_pid()")


async def worker_pid(conn):
    return await conn.fetchval("SELECT worker_pid FROM ducklake.worker_stats()")


async def worker_idle(conn):
    """Every session is closed and every arena page is free again."""
    await until(
        lambda: conn.fetchval(
            "SELECT active_sessions = 0 AND free_arena_pages = arena_pages"
            " FROM ducklake.worker_stats()"
        ),
        "the worker to release sessions and pages",
    )


async def snapshots(conn):
    return await conn.fetchval("SELECT count(*) FROM ducklake.ducklake_snapshot")


async def tagged(conn, tag):
    return await conn.fetchval("SELECT count(*) FROM lake WHERE s = $1", tag)


async def lock_waiting(conn, pid):
    return await conn.fetchval(
        "SELECT count(*) > 0 FROM pg_locks WHERE pid = $1 AND NOT granted", pid
    )


class Gate:
    """Holds the advisory lock that a scan of `gate` waits for."""

    def __init__(self, conn, key):
        self.conn = conn
        self.key = key

    async def open(self):
        await self.conn.execute(f"SELECT pg_advisory_unlock({self.key})")


async def close_gate(site, key):
    conn = await site.connect()
    await conn.execute(f"SELECT pg_advisory_lock({key})")
    return Gate(conn, key)


async def block_commits(site):
    """Holds every DuckLake commit of the database at its metadata write."""
    conn = await site.connect()
    await conn.execute("BEGIN")
    await conn.execute("LOCK TABLE ducklake.ducklake_snapshot IN SHARE MODE")
    return conn


class Parked:
    def __init__(self, conn, pid, task=None):
        self.conn = conn
        self.pid = pid
        self.task = task


async def park_idle(site):
    conn = await site.connect()
    assert await conn.fetchval("SELECT count(*) FROM lake") == ROWS
    return Parked(conn, await pid_of(conn))


async def park_cursor(site):
    """A transaction that stopped reading a result: its pages stay held."""
    conn = await site.connect()
    await conn.execute("BEGIN")
    await conn.execute(CURSOR)
    assert len(await conn.fetch("FETCH 2 FROM c")) == 2
    return Parked(conn, await pid_of(conn))


async def park_scan(site, admin, key):
    """A statement whose backend is inside a scan the worker asked for."""
    conn = await site.connect(user="wf_scanner")
    await conn.execute(f"SET wf.gate = '{key}'")
    pid = await pid_of(conn)
    task = asyncio.ensure_future(conn.fetchval(SCAN))
    await until(lambda: lock_waiting(admin, pid), "the scan to reach its gate")
    return Parked(conn, pid, task)


async def park_write(site, tag):
    """A transaction block with an open transaction in the worker."""
    conn = await site.connect()
    before = site.data_files()
    await conn.execute("BEGIN")
    await conn.execute("INSERT INTO heap_log VALUES ($1)", tag)
    await conn.execute(
        f"INSERT INTO lake SELECT g, '{tag}' FROM generate_series(1, {BATCH}) g"
    )
    assert len(site.data_files() - before) == 1
    return Parked(conn, await pid_of(conn))


async def park_commit(site, admin, tag):
    """A COMMIT stopped while its backend writes the metadata for the worker.
    Needs block_commits()."""
    parked = await park_write(site, tag)
    parked.task = asyncio.ensure_future(parked.conn.execute("COMMIT"))
    await until(lambda: lock_waiting(admin, parked.pid), "the commit to reach its lock")
    return parked


async def park_busy(site, admin):
    """A statement the worker computes for a long time."""
    conn = await site.connect()
    pid = await pid_of(conn)
    before = await admin.fetchval("SELECT active_sessions FROM ducklake.worker_stats()")
    task = asyncio.ensure_future(conn.fetchval(BUSY))
    await until(
        lambda: admin.fetchval(
            "SELECT s.active_sessions > $1 AND a.wait_event_type = 'Extension'"
            " FROM ducklake.worker_stats() s, pg_stat_activity a WHERE a.pid = $2",
            before,
            pid,
        ),
        "the worker to run the statement",
    )
    return Parked(conn, pid, task)


async def set_system(conn, name, value):
    if value is None:
        await conn.execute(f"ALTER SYSTEM RESET {name}")
    else:
        await conn.execute(f"ALTER SYSTEM SET {name} = '{value}'")
    await conn.execute("SELECT pg_reload_conf()")


async def start_worker(conn):
    assert await conn.fetchval("SELECT count(*) FROM lake WHERE i = 0") == 0
    return await worker_pid(conn)


async def stop_worker(conn):
    """Terminates the worker; the next statement that needs it starts another."""
    pid = await worker_pid(conn)
    if pid:
        await conn.execute(f"SELECT pg_terminate_backend({pid})")
        await until_dead(pid, "the worker")


async def kill_worker(admin, pid, how):
    if how == "pg_terminate_backend":
        assert await admin.fetchval(f"SELECT pg_terminate_backend({pid})")
    elif how == "pg_cancel_backend":
        assert await admin.fetchval(f"SELECT pg_cancel_backend({pid})")
    else:
        os.kill(pid, getattr(signal, how))


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    if os.environ.get("E2E_PG_HOST"):
        pytest.skip("needs a cluster whose processes the test can signal")
    pg = PgCluster(tmp_path_factory.mktemp("failures"))
    pg.initdb()
    pg.start()
    yield pg
    pg.pgctl(["-m", "immediate", "stop"], check=False, capture_output=True)
    pg.port_lock.release()
    shutil.rmtree(pg.pgdata, ignore_errors=True)


def ensure_running(pg):
    pid_file = pg.pgdata / "postmaster.pid"
    if not (pid_file.exists() and alive(int(pid_file.read_text().split()[0]))):
        pg.start()
    pg.wait_ready()


@pytest.fixture
async def site(server):
    ensure_running(server)
    db = f"wf_{os.urandom(5).hex()}"
    server.psql("postgres", f"CREATE DATABASE {db}")
    server.psql(db, *SETUP)
    site = Site(server, db)
    yield site
    await site.close()
    ensure_running(server)
    server.psql(
        "postgres",
        "ALTER SYSTEM RESET ALL",
        "SELECT pg_reload_conf()",
        f"DROP DATABASE {db} WITH (FORCE)",
    )


# ---------------------------------------------------------------------------
# A. A backend goes away

CLEAN_EXITS = ["pg_terminate_backend", "disconnect"]
STATES = ["idle", "cursor", "scan", "write", "commit"]


async def park(site, admin, state, tag):
    if state == "idle":
        return await park_idle(site)
    if state == "cursor":
        return await park_cursor(site)
    if state == "scan":
        return await park_scan(site, admin, 1)
    if state == "write":
        return await park_write(site, tag)
    return await park_commit(site, admin, tag)


@pytest.mark.parametrize("state", STATES)
@pytest.mark.parametrize("how", CLEAN_EXITS)
async def test_backend_clean_exit_releases_its_share(site, how, state):
    """A backend that is terminated or whose client disconnects: the worker
    keeps running, rolls back the backend's transaction, deletes the data files
    it wrote, and takes back its sessions, pages and DuckLake attach."""
    admin = await site.connect()
    worker = await start_worker(admin)
    crashes = site.crash_restarts()
    files = site.data_files()
    before = await snapshots(admin)
    gate = await close_gate(site, 1)
    blocker = await block_commits(site) if state == "commit" else None
    bystander = await park_write(site, "bystander")

    victim = await park(site, admin, state, "victim")
    stats = await admin.fetchrow("SELECT * FROM ducklake.worker_stats()")
    if state in ("cursor", "scan"):
        assert stats["active_sessions"] >= 1
        assert stats["free_arena_pages"] < stats["arena_pages"]
    if state == "commit":
        assert stats["active_sessions"] == 1
    assert attach_name(victim.pid) in site.attaches()

    async def gone():
        return not await admin.fetchval(
            "SELECT count(*) FROM pg_stat_activity WHERE pid = $1", victim.pid
        )

    if how == "pg_terminate_backend":
        assert await admin.fetchval(f"SELECT pg_terminate_backend({victim.pid})")
    else:
        victim.conn.terminate()
    # A backend that waits for a lock does not notice that its client left.
    if how == "disconnect" and state in ("scan", "commit"):
        assert not await gone()
    else:
        await until(gone, "the backend to exit")
    await gate.open()
    if blocker:
        await blocker.execute("ROLLBACK")
    await until(gone, "the backend to exit")
    if victim.task:
        await loses_connection(victim.task)

    assert await worker_pid(admin) == worker
    assert site.crash_restarts() == crashes
    await worker_idle(admin)

    async def detached():
        return attach_name(victim.pid) not in site.attaches()

    await until(detached, "the worker to drop the backend's attach")

    # The COMMIT of a client that left while it waited still completes.
    committed = how == "disconnect" and state == "commit"
    assert await tagged(admin, "victim") == (BATCH if committed else 0)
    assert await admin.fetchval("SELECT count(*) FROM heap_log") == (1 if committed else 0)
    assert await snapshots(admin) == before + (1 if committed else 0)

    # Its uncommitted data file is gone; the open transaction's is still there.
    async def files_left():
        return len(site.data_files() - files) == (2 if committed else 1)

    await until(files_left, "the worker to delete the backend's data file")

    assert await tagged(bystander.conn, "bystander") == BATCH
    await bystander.conn.execute("COMMIT")
    assert await tagged(admin, "bystander") == BATCH
    fresh = await site.connect()
    assert await fresh.fetchval(INTACT) == ROWS


async def test_backend_clean_exit_spares_running_statements(site):
    """Statements and transactions of other backends run on while backends in
    every state are terminated."""
    admin = await site.connect()
    worker = await start_worker(admin)
    victims_gate = await close_gate(site, 1)
    others_gate = await close_gate(site, 2)
    blocker = await block_commits(site)

    scan = await park_scan(site, admin, 2)
    cursor = await park_cursor(site)
    writer = await park_write(site, "bystander")

    victims = [await park(site, admin, state, f"victim_{state}") for state in STATES]
    for victim in victims:
        assert await admin.fetchval(f"SELECT pg_terminate_backend({victim.pid})")
    await until(
        lambda: admin.fetchval(
            "SELECT count(*) = 0 FROM pg_stat_activity WHERE pid = ANY($1::int[])",
            [victim.pid for victim in victims],
        ),
        "the backends to exit",
    )
    await victims_gate.open()
    await blocker.execute("ROLLBACK")

    await others_gate.open()
    assert await asyncio.wait_for(scan.task, WAIT) == ROWS
    rest = await asyncio.wait_for(cursor.conn.fetch("FETCH ALL FROM c"), WAIT)
    assert len(rest) == CURSOR_ROWS - 2
    await cursor.conn.execute("COMMIT")
    assert await tagged(writer.conn, "bystander") == BATCH
    await writer.conn.execute("COMMIT")

    assert await worker_pid(admin) == worker
    await worker_idle(admin)
    assert await tagged(admin, "bystander") == BATCH
    assert await admin.fetchval("SELECT count(*) FROM lake") == ROWS + BATCH
    assert await admin.fetchval("SELECT array_agg(tag) FROM heap_log") == ["bystander"]


@pytest.mark.parametrize("state", STATES)
async def test_backend_sigkill_restarts_the_server(site, state):
    """A backend killed with a signal: PostgreSQL terminates every process,
    the worker included, and reinitializes. Every session is lost, nothing
    uncommitted survives, and the data files of open transactions stay behind
    until ducklake.cleanup_orphaned_files() removes them."""
    admin = await site.connect()
    worker = await start_worker(admin)
    crashes = site.crash_restarts()
    postmaster = site.postmaster_pid()
    files = site.data_files()
    before = await snapshots(admin)
    await close_gate(site, 1)
    await close_gate(site, 2)
    if state == "commit":
        await block_commits(site)

    notices = []
    idle = await park_idle(site)
    idle.conn.add_log_listener(lambda _, message: notices.append(message.sqlstate))
    elsewhere = await site.connect(db="postgres")
    scan = await park_scan(site, admin, 2)
    cursor = await park_cursor(site)
    writer = await park_write(site, "bystander")
    victim = await park(site, admin, state, "victim")
    orphans = site.data_files() - files
    assert len(orphans) == (2 if state in ("write", "commit") else 1)

    os.kill(victim.pid, signal.SIGKILL)

    await loses_connection(scan.task)
    for conn in (idle.conn, elsewhere, cursor.conn, writer.conn, victim.conn, admin):
        await loses_connection(conn.fetchval("SELECT 1"))
    # crash_shutdown: "terminating connection because of crash of another server process"
    assert notices == ["57P02"]
    await until_dead(worker, "the worker")

    admin = await site.reconnect()
    assert site.crash_restarts() == crashes + 1
    assert site.postmaster_pid() == postmaster
    # The registry is new: no worker until a statement needs one.
    assert await worker_pid(admin) is None
    assert await admin.fetchval("SELECT count(*) FROM lake") == ROWS
    stats = await admin.fetchrow("SELECT * FROM ducklake.worker_stats()")
    assert stats["worker_pid"] not in (None, worker)
    assert stats["free_arena_pages"] == stats["arena_pages"]

    assert await tagged(admin, "victim") == 0
    assert await tagged(admin, "bystander") == 0
    assert await admin.fetchval("SELECT count(*) FROM heap_log") == 0
    assert await snapshots(admin) == before

    assert site.data_files() - files == orphans
    removed = site.psql("SELECT * FROM ducklake.cleanup_orphaned_files()").split()
    assert orphans <= set(removed)
    assert not site.data_files() & orphans
    assert await admin.fetchval(INTACT) == ROWS


# ---------------------------------------------------------------------------
# B. The worker goes away

CLEAN_WORKER_EXITS = ["pg_terminate_backend", "SIGTERM"]


@pytest.mark.parametrize("how", CLEAN_WORKER_EXITS)
async def test_worker_clean_exit(site, how):
    """The worker exits with an error: the server and every session stay.
    Statements the worker was
    running fail, transactions it held are lost and can only roll back, their
    data files are deleted, and the next statement starts a new worker."""
    admin = await site.connect()
    worker = await start_worker(admin)
    crashes = site.crash_restarts()
    files = site.data_files()
    before = await snapshots(admin)
    gate = await close_gate(site, 1)
    blocker = await block_commits(site)

    idle = await park_idle(site)
    reader = await site.connect()
    await reader.execute("BEGIN")
    assert await reader.fetchval("SELECT count(*) FROM lake") == ROWS
    cursor = await park_cursor(site)
    scan = await park_scan(site, admin, 1)
    writer = await park_write(site, "writer")
    leaver = await park_write(site, "leaver")
    committer = await park_commit(site, admin, "committer")
    busy = await park_busy(site, admin)
    assert len(site.data_files() - files) == 3

    await kill_worker(admin, worker, how)
    await until_dead(worker, "the worker")
    assert site.crash_restarts() == crashes
    assert f'background worker "{WORKER}" (PID {worker}) exited with exit code 1' in site.log()
    # Its transactions were rolled back on the way out.
    assert site.data_files() == files

    # A statement that waits for the worker fails at once.
    await fails(busy.task, WORKER_EXITED, WORKER_EXITED_RUNNING)
    # A backend busy with its own part of a statement finds out when it is done.
    await still_running(scan.task)
    await gate.open()
    await fails(scan.task, WORKER_EXITED, WORKER_EXITED_RUNNING)
    await still_running(committer.task)
    await blocker.execute("ROLLBACK")
    await fails(
        committer.task, WORKER_EXITED, f"{COMMIT_FAILED}: IO Error: {WORKER_EXITED_RUNNING}"
    )

    # Nothing restarts the worker but a statement that needs it.
    assert await worker_pid(admin) is None
    assert await idle.conn.fetchval("SELECT count(*) FROM lake") == ROWS
    replacement = await worker_pid(admin)
    assert replacement not in (None, worker)

    # A block that only read goes on.
    assert await reader.fetchval("SELECT count(*) FROM lake") == ROWS
    await reader.execute("COMMIT")

    # A block that wrote has lost its transaction in the worker.
    await fails(writer.conn.fetchval("SELECT count(*) FROM lake"), RETRY_TRANSACTION, TRANSACTION_LOST)
    await fails(writer.conn.fetchval("SELECT 1"), "25P02", "current transaction is aborted")
    assert await writer.conn.execute("COMMIT") == "ROLLBACK"
    await fails(
        leaver.conn.execute("COMMIT"),
        RETRY_TRANSACTION,
        f"{COMMIT_FAILED}: IO Error: {TRANSACTION_LOST}",
    )
    # A COMMIT that failed leaves the block aborted, like any failed statement.
    for conn in (leaver.conn, committer.conn):
        await fails(conn.fetchval("SELECT 1"), "25P02", "current transaction is aborted")
        await conn.execute("ROLLBACK")

    # Rows of pages the backend still maps are read; the next page fails.
    assert len(await cursor.conn.fetch("FETCH 2 FROM c")) == 2
    await fails(cursor.conn.fetch("FETCH ALL FROM c"), WORKER_EXITED, WORKER_EXITED_RUNNING)
    await cursor.conn.execute("ROLLBACK")

    for conn in (writer.conn, leaver.conn, committer.conn, cursor.conn, scan.conn, busy.conn):
        assert await conn.fetchval("SELECT count(*) FROM lake") == ROWS
    assert await admin.fetchval("SELECT count(*) FROM heap_log") == 0
    assert await snapshots(admin) == before
    assert await worker_pid(admin) == replacement
    await worker_idle(admin)
    assert site.data_files() == files


async def test_cancel_of_the_worker_is_ignored(site):
    """A cancel sent to the worker ends nothing: statements are cancelled
    through their backends."""
    admin = await site.connect()
    worker = await start_worker(admin)
    writer = await park_write(site, "kept")
    busy = await park_busy(site, admin)

    assert await admin.fetchval(f"SELECT pg_cancel_backend({worker})")
    os.kill(worker, signal.SIGINT)
    await still_running(busy.task)
    assert await worker_pid(admin) == worker

    assert await admin.fetchval(f"SELECT pg_cancel_backend({busy.pid})")
    await fails(busy.task, "57014", "canceling statement due to user request")
    await writer.conn.execute("COMMIT")
    assert await tagged(admin, "kept") == BATCH
    assert await worker_pid(admin) == worker


async def test_worker_exit_fails_statements_waiting_for_admission(site):
    admin = await site.connect()
    await set_system(admin, "ducklake.max_worker_sessions", 1)
    await stop_worker(admin)
    worker = await start_worker(admin)
    await park_cursor(site)
    waiter = await site.connect()
    pid = await pid_of(waiter)
    task = asyncio.ensure_future(waiter.fetchval("SELECT count(*) FROM lake"))
    await until(
        lambda: admin.fetchval(
            "SELECT s.active_sessions = 1 AND a.wait_event_type = 'Extension'"
            " FROM ducklake.worker_stats() s, pg_stat_activity a WHERE a.pid = $1",
            pid,
        ),
        "the statement to wait for the worker",
    )
    await still_running(task)

    await kill_worker(admin, worker, "pg_terminate_backend")
    await fails(task, WORKER_EXITED, WORKER_EXITED_WAITING)
    assert await waiter.fetchval("SELECT count(*) FROM lake") == ROWS


@pytest.mark.parametrize("how", ["pg_terminate_backend", "SIGKILL"])
async def test_worker_lost_after_the_commit_record(site, how):
    """Once the commit record is written the worker has no part in the commit
    left: the transaction is committed whatever happens to the worker."""
    admin = await site.connect()
    worker = await start_worker(admin)
    before = await snapshots(admin)
    writer = await park_write(site, "durable")
    await set_system(admin, "synchronous_standby_names", "nobody")
    await until(
        lambda: admin.fetchval("SELECT current_setting('synchronous_standby_names') = 'nobody'"),
        "the configuration to load",
    )
    commit = asyncio.ensure_future(writer.conn.execute("COMMIT"))
    await until(
        lambda: admin.fetchval(
            "SELECT wait_event = 'SyncRep' FROM pg_stat_activity WHERE pid = $1", writer.pid
        ),
        "the commit to wait for its standby",
    )
    # Not visible to others before the wait ends.
    assert await tagged(admin, "durable") == 0

    await kill_worker(admin, worker, how)
    await until_dead(worker, "the worker")
    if how == "SIGKILL":
        await loses_connection(commit)
        admin = await site.reconnect()
        await set_system(admin, "synchronous_standby_names", None)
    else:
        await still_running(commit)
        await set_system(admin, "synchronous_standby_names", None)
        assert await asyncio.wait_for(commit, WAIT) == "COMMIT"
    assert await tagged(admin, "durable") == BATCH
    assert await admin.fetchval(INTACT) == ROWS
    assert await admin.fetchval("SELECT array_agg(tag) FROM heap_log") == ["durable"]
    assert await snapshots(admin) == before + 1


async def test_worker_exit_concerns_one_database(site):
    admin = await site.connect()
    worker = await start_worker(admin)
    other_db = f"{site.db}_other"
    site.psql(f"CREATE DATABASE {other_db}", db="postgres")
    try:
        site.psql(
            "CREATE EXTENSION pg_ducklake",
            "CREATE TABLE t (i int) USING ducklake",
            db=other_db,
        )
        other = await site.connect(db=other_db)
        await other.execute("BEGIN")
        await other.execute("INSERT INTO t SELECT g FROM generate_series(1, 10) g")
        other_worker = await worker_pid(other)
        assert other_worker not in (None, worker)

        await kill_worker(admin, worker, "pg_terminate_backend")
        await until_dead(worker, "the worker")

        assert await other.fetchval("SELECT count(*) FROM t") == 10
        await other.execute("COMMIT")
        assert await worker_pid(other) == other_worker
        assert await other.fetchval("SELECT count(*) FROM t") == 10
    finally:
        for conn in site.conns:
            conn.terminate()
        site.psql(f"DROP DATABASE {other_db} WITH (FORCE)", db="postgres")


def test_worker_exit_drops_duckdb_session_state(site):
    """Settings, variables, temporary tables and secrets a backend created with
    ducklake.raw_query() live in the worker's engine and go with it."""
    probe = """SELECT * FROM ducklake.query($$
        SELECT getvariable('wf_v'), current_setting('preserve_insertion_order'),
               (SELECT count(*) FROM duckdb_tables() WHERE table_name = 'wf_temp'),
               (SELECT count(*) FROM duckdb_secrets() WHERE name = 'wf_secret')$$)"""
    out = site.psql(
        "SELECT ducklake.raw_query($$SET VARIABLE wf_v = 42$$)",
        "SELECT ducklake.raw_query($$SET preserve_insertion_order = false$$)",
        "SELECT ducklake.raw_query($$CREATE TEMP TABLE wf_temp AS SELECT 1 AS x$$)",
        "SELECT ducklake.raw_query($$CREATE SECRET wf_secret (TYPE S3, KEY_ID 'k', SECRET 's')$$)",
        probe,
        "SELECT pg_terminate_backend(worker_pid) FROM ducklake.worker_stats()",
        """DO $$ BEGIN
               WHILE EXISTS (SELECT 1 FROM ducklake.worker_stats() WHERE worker_pid IS NOT NULL) LOOP
                   PERFORM pg_sleep(0.01);
               END LOOP;
           END $$""",
        probe,
    )
    assert [line for line in out.splitlines() if line] == ["42|f|1|1", "t", "|t|0|0"]


async def test_worker_sigkill_restarts_the_server(site):
    """The worker killed with a signal, as the kernel's OOM killer does: the
    same crash restart as for a killed backend, for every database."""
    admin = await site.connect()
    worker = await start_worker(admin)
    crashes = site.crash_restarts()
    postmaster = site.postmaster_pid()
    files = site.data_files()
    before = await snapshots(admin)
    await close_gate(site, 1)
    await block_commits(site)

    notices = []
    idle = await park_idle(site)
    idle.conn.add_log_listener(lambda _, message: notices.append(message.sqlstate))
    elsewhere = await site.connect(db="postgres")
    cursor = await park_cursor(site)
    scan = await park_scan(site, admin, 1)
    writer = await park_write(site, "writer")
    committer = await park_commit(site, admin, "committer")
    busy = await park_busy(site, admin)
    orphans = site.data_files() - files
    assert len(orphans) == 2

    os.kill(worker, signal.SIGKILL)

    for task in (busy.task, scan.task, committer.task):
        await loses_connection(task)
    for conn in (idle.conn, elsewhere, cursor.conn, writer.conn, admin):
        await loses_connection(conn.fetchval("SELECT 1"))
    assert notices == ["57P02"]

    admin = await site.reconnect()
    assert site.crash_restarts() == crashes + 1
    assert site.postmaster_pid() == postmaster
    assert f'background worker "{WORKER}" (PID {worker}) was terminated by signal 9' in site.log()
    assert await worker_pid(admin) is None
    assert await admin.fetchval("SELECT count(*) FROM lake") == ROWS
    assert await worker_pid(admin) not in (None, worker)

    # The commit that was in flight is absent as a whole.
    assert await tagged(admin, "committer") == 0
    assert await tagged(admin, "writer") == 0
    assert await admin.fetchval("SELECT count(*) FROM heap_log") == 0
    assert await snapshots(admin) == before
    assert await admin.fetchval("SELECT count(*) FROM ducklake.ducklake_data_file") == 1

    assert site.data_files() - files == orphans
    removed = site.psql("SELECT * FROM ducklake.cleanup_orphaned_files()").split()
    assert orphans <= set(removed)
    assert await admin.fetchval(INTACT) == ROWS


async def test_worker_sigkill_without_restart_after_crash(site):
    """With restart_after_crash off the server stays down after the crash."""
    admin = await site.connect()
    worker = await start_worker(admin)
    writer = await park_write(site, "writer")
    await set_system(admin, "restart_after_crash", "off")
    await until(
        lambda: admin.fetchval("SELECT current_setting('restart_after_crash') = 'off'"),
        "the configuration to load",
    )
    postmaster = site.postmaster_pid()

    os.kill(worker, signal.SIGKILL)
    await until_dead(postmaster, "the postmaster")
    await loses_connection(writer.conn.fetchval("SELECT 1"))
    assert 'shutting down because "restart_after_crash" is off' in site.log()

    site.pg.start()
    admin = await site.reconnect()
    assert await admin.fetchval("SELECT count(*) FROM lake") == ROWS
    assert await tagged(admin, "writer") == 0


async def test_out_of_memory_fails_one_statement(site):
    """A query over ducklake.worker_memory_limit, without a spill directory
    and over the limit of one, is an error of that statement only."""
    admin = await site.connect()
    spill = site.pg.pgdata / "wf_spill"
    spill.mkdir(exist_ok=True)
    big = (
        "SELECT count(*) FROM"
        " (SELECT DISTINCT a.i, b.i, a.s FROM lake a, lake b WHERE b.i <= 100) q"
    )
    cases = [
        (None, "temp_directory = ''", "no temporary directory is specified"),
        (
            spill,
            "max_temp_directory_size = '32MiB'",
            "This limit was set by the 'max_temp_directory_size' setting",
        ),
    ]
    for committed, (directory, settings, reason) in enumerate(cases):
        await set_system(admin, "ducklake.worker_memory_limit", 128)
        await set_system(admin, "ducklake.worker_temp_directory", directory)
        await admin.execute(
            f"ALTER DATABASE {site.db} SET ducklake.worker_duckdb_settings = $${settings}$$"
        )
        await stop_worker(admin)
        # A new backend: the database setting is read when a session starts.
        session = await site.connect()
        worker = await start_worker(session)
        assert site.duckdb("SELECT current_setting('memory_limit')") == ["128.0 MiB"]
        writer = await park_write(site, f"writer_{committed}")
        cursor = await park_cursor(site)

        for _ in range(2):
            with pytest.raises(asyncpg.PostgresError) as error:
                await asyncio.wait_for(session.fetchval(big), WAIT)
            assert error.value.sqlstate == "53200"
            assert "Out of Memory Error" in str(error.value) and reason in str(error.value)

        assert await worker_pid(admin) == worker
        rows = 3 * (ROWS + committed * BATCH)
        assert len(await cursor.conn.fetch("FETCH ALL FROM c")) == rows - 2
        await cursor.conn.execute("COMMIT")
        await writer.conn.execute("COMMIT")
        assert await tagged(session, f"writer_{committed}") == BATCH
        await worker_idle(admin)
        used, spilled = site.duckdb(
            "SELECT sum(memory_usage_bytes)::BIGINT, sum(temporary_storage_bytes)::BIGINT"
            " FROM duckdb_memory()"
        )[0].split("|")
        assert int(used) < 16 * 1024 * 1024 and int(spilled) == 0
        assert [p for p in spill.rglob("*") if p.is_file() and p.stat().st_size > 0] == []


async def test_default_limits_of_the_engine(site):
    """Without settings the worker spills below base/pgsql_tmp, logs its
    limits, and a worker started beside another one gets half its memory."""
    admin = await site.connect()
    await start_worker(admin)
    oid = await admin.fetchval("SELECT oid FROM pg_database WHERE datname = current_database()")
    temp = site.pg.pgdata / "base" / "pgsql_tmp" / f"pgsql_tmp_ducklake.{oid}"
    limit, directory = site.duckdb(
        "SELECT current_setting('memory_limit'), current_setting('temp_directory')"
    )[0].split("|")
    assert Path(directory).resolve() == temp.resolve()
    assert f'{WORKER}: memory limit {limit}, temporary directory "{directory}"' in site.log()

    def mebibytes(setting):
        value, unit = setting.split()
        return float(value) * {"MiB": 1, "GiB": 1024}[unit]

    other_db = f"{site.db}_other"
    site.psql(f"CREATE DATABASE {other_db}", db="postgres")
    try:
        site.psql("CREATE EXTENSION pg_ducklake", db=other_db)
        other = site.psql(
            "SELECT * FROM ducklake.query($$SELECT current_setting('memory_limit')$$)",
            db=other_db,
        ).strip()
        assert mebibytes(other) == pytest.approx(mebibytes(limit) / 2, rel=0.02)

        await set_system(admin, "temp_file_limit", "32MB")
        await stop_worker(admin)
        await start_worker(admin)
        assert site.duckdb("SELECT current_setting('max_temp_directory_size')") == ["32.0 MiB"]
    finally:
        site.psql(f"DROP DATABASE {other_db} WITH (FORCE)", db="postgres")


async def test_engine_invalidation_restarts_the_worker(site):
    """An internal error of DuckDB invalidates the engine. The statement gets
    the error, then the worker exits like a terminated one and the next
    statement starts a new engine."""
    admin = await site.connect()
    await admin.execute("CREATE TABLE fragile (i int) USING ducklake")
    await admin.execute("INSERT INTO fragile VALUES (1), (2)")
    table_id = await admin.fetchval(
        "SELECT table_id FROM ducklake.ducklake_table"
        " WHERE table_name = 'fragile' AND end_snapshot IS NULL"
    )
    crashes = site.crash_restarts()
    files = site.data_files()
    gate = await close_gate(site, 1)
    idle = await park_idle(site)
    scan = await park_scan(site, admin, 1)
    writer = await park_write(site, "writer")

    # Stored stats below the rows of the file make dropping the file fail.
    stats = "UPDATE ducklake.ducklake_table_stats SET record_count = $1 WHERE table_id = $2"
    await admin.execute(stats, 0, table_id)
    for _ in range(2):
        worker = await start_worker(admin)
        with pytest.raises(asyncpg.PostgresError) as error:
            await asyncio.wait_for(admin.execute("DELETE FROM fragile"), WAIT)
        assert error.value.sqlstate == "XX000"
        assert "INTERNAL Error: Failed to commit DuckLake transaction" in str(error.value)
        await until_dead(worker, "the invalidated worker")
    assert site.crash_restarts() == crashes
    assert site.log().count("duckdb worker engine was invalidated, restarting") == 2
    assert site.data_files() == files

    assert await idle.conn.fetchval("SELECT count(*) FROM lake") == ROWS
    await gate.open()
    await fails(scan.task, WORKER_EXITED, WORKER_EXITED_RUNNING)
    await fails(writer.conn.execute("COMMIT"), RETRY_TRANSACTION, TRANSACTION_LOST)
    await writer.conn.execute("ROLLBACK")

    await admin.execute(stats, 2, table_id)
    await admin.execute("DELETE FROM fragile")
    assert await admin.fetchval("SELECT count(*) FROM fragile") == 0
    assert await tagged(admin, "writer") == 0
    await worker_idle(admin)


async def test_worker_that_cannot_start(site):
    """A setting DuckDB refuses keeps the worker from starting: each statement
    that needs it makes one attempt and fails with the reason."""
    admin = await site.connect()
    await start_worker(admin)
    crashes = site.crash_restarts()
    await admin.execute(
        f"ALTER DATABASE {site.db} SET ducklake.worker_duckdb_settings = 'threads = 0'"
    )
    await stop_worker(admin)
    failures = site.log().count("duckdb worker failed to initialize")

    attempts = 3
    for _ in range(attempts):
        session = await site.connect()
        await fails(
            session.fetchval("SELECT count(*) FROM lake"),
            "F0000",
            'duckdb worker failed to start: Invalid Input Error: ducklake.worker_duckdb_settings:'
            ' cannot set "threads": Must have at least 1 thread!',
        )
        assert await session.fetchval("SELECT count(*) FROM gate WHERE i < 10") == 9
    assert await worker_pid(admin) is None
    assert site.log().count("duckdb worker failed to initialize") == failures + attempts
    assert site.crash_restarts() == crashes
    assert not await admin.fetchval(
        "SELECT count(*) FROM pg_stat_activity WHERE backend_type = $1 AND datname = $2",
        WORKER,
        site.db,
    )

    await admin.execute(f"ALTER DATABASE {site.db} RESET ducklake.worker_duckdb_settings")
    session = await site.connect()
    assert await session.fetchval("SELECT count(*) FROM lake") == ROWS


async def park_starting_worker(site, admin):
    """A worker stopped while it starts, and the statement that started it."""
    await stop_worker(admin)
    blocker = await site.connect()
    await blocker.execute("BEGIN")
    await blocker.execute("LOCK TABLE ducklake.ducklake_metadata IN ACCESS EXCLUSIVE MODE")
    starter = await site.connect()
    pid = await pid_of(starter)
    task = asyncio.ensure_future(starter.fetchval("SELECT count(*) FROM lake"))
    worker = await until(
        lambda: admin.fetchval(
            "SELECT pid FROM pg_stat_activity"
            " WHERE backend_type = $1 AND datname = $2 AND wait_event_type = 'Lock'",
            WORKER,
            site.db,
        ),
        "the starting worker to wait for its lock",
    )
    assert await worker_pid(admin) is None
    return blocker, Parked(starter, pid, task), worker


async def test_worker_terminated_while_starting(site):
    admin = await site.connect()
    blocker, starter, worker = await park_starting_worker(site, admin)
    await kill_worker(admin, worker, "pg_terminate_backend")
    await fails(starter.task, "57P03", "failed to start; see the server log")
    await blocker.execute("ROLLBACK")
    assert await starter.conn.fetchval("SELECT count(*) FROM lake") == ROWS


@pytest.mark.parametrize("how", ["pg_terminate_backend", "pg_cancel_backend"])
async def test_starting_worker_outlives_its_starter(site, how):
    """The backend that started a worker stops waiting for it; the worker
    finishes starting and serves the others."""
    admin = await site.connect()
    blocker, starter, worker = await park_starting_worker(site, admin)
    other = await site.connect()
    waiting = asyncio.ensure_future(other.fetchval("SELECT count(*) FROM lake"))
    await kill_worker(admin, starter.pid, how)
    if how == "pg_cancel_backend":
        await fails(starter.task, "57014", "canceling statement due to user request")
    else:
        await loses_connection(starter.task)
    await still_running(waiting)
    await blocker.execute("ROLLBACK")
    assert await asyncio.wait_for(waiting, WAIT) == ROWS
    assert await worker_pid(admin) == worker


async def test_worker_sigkill_while_starting(site):
    """A worker that dies of a signal each time it starts takes the server
    through one crash restart per statement that tried to start it."""
    admin = await site.connect()
    crashes = site.crash_restarts()
    for attempt in range(1, 3):
        blocker, starter, worker = await park_starting_worker(site, admin)
        os.kill(worker, signal.SIGKILL)
        await loses_connection(starter.task)
        admin = await site.reconnect()
        assert site.crash_restarts() == crashes + attempt
        assert await worker_pid(admin) is None
    assert await admin.fetchval("SELECT count(*) FROM lake") == ROWS


async def test_waits_for_a_frozen_worker_can_be_cancelled(site):
    """A worker that makes no progress: statements wait, and every wait ends
    with a cancel, a timeout or the termination of its backend."""
    admin = await site.connect()
    worker = await start_worker(admin)
    writer = await park_write(site, "writer")
    session = await site.connect()
    terminated = await site.connect()
    site.freeze(worker)

    await session.execute("SET statement_timeout = '500ms'")
    await fails(
        session.fetchval("SELECT count(*) FROM lake"),
        "57014",
        "canceling statement due to statement timeout",
    )
    await session.execute("RESET statement_timeout")

    async def waiting_for_worker(pid):
        await until(
            lambda: admin.fetchval(
                "SELECT wait_event_type = 'Extension' FROM pg_stat_activity WHERE pid = $1", pid
            ),
            "the statement to wait for the worker",
        )

    session_pid = await pid_of(session)
    select = asyncio.ensure_future(session.fetchval("SELECT count(*) FROM lake"))
    await waiting_for_worker(session_pid)
    assert await admin.fetchval(f"SELECT pg_cancel_backend({session_pid})")
    await fails(select, "57014", "canceling statement due to user request")

    commit = asyncio.ensure_future(writer.conn.execute("COMMIT"))
    await waiting_for_worker(writer.pid)
    assert await admin.fetchval(f"SELECT pg_cancel_backend({writer.pid})")
    await fails(commit, "57014", f"{COMMIT_FAILED}:")
    await writer.conn.execute("ROLLBACK")

    terminated_pid = await pid_of(terminated)
    doomed = asyncio.ensure_future(terminated.fetchval("SELECT count(*) FROM lake"))
    await waiting_for_worker(terminated_pid)
    assert await admin.fetchval(f"SELECT pg_terminate_backend({terminated_pid})")
    await loses_connection(doomed)

    # Statements that need no DuckDB are not held up.
    assert await admin.fetchval("SELECT count(*) FROM gate WHERE i < 10") == 9
    assert await worker_pid(admin) == worker

    site.thaw()
    assert await session.fetchval("SELECT count(*) FROM lake") == ROWS
    assert await tagged(session, "writer") == 0
    await worker_idle(admin)


# ---------------------------------------------------------------------------
# C. The server goes away


@pytest.mark.parametrize("mode", ["fast", "immediate"])
async def test_server_shutdown_with_open_worker_transactions(site, mode):
    """A shutdown does not wait for the worker's statements or transactions. A
    fast one lets the worker roll back and delete its files; an immediate one
    leaves them behind. The restarted server has no worker until it needs one."""
    admin = await site.connect()
    worker = await start_worker(admin)
    files = site.data_files()
    writer = await park_write(site, "writer")
    busy = await park_busy(site, admin)

    started = time.monotonic()
    site.pg.pgctl(["-m", mode, "stop"], capture_output=True)
    assert time.monotonic() - started < WAIT
    assert not alive(worker)
    await loses_connection(busy.task)
    await loses_connection(writer.conn.fetchval("SELECT 1"))
    assert len(site.data_files() - files) == (0 if mode == "fast" else 1)

    site.pg.start()
    admin = await site.reconnect()
    assert await worker_pid(admin) is None
    assert await admin.fetchval("SELECT count(*) FROM lake") == ROWS
    assert await tagged(admin, "writer") == 0
    assert await worker_pid(admin) not in (None, worker)


async def test_postmaster_sigkill(site):
    """Without a postmaster the worker exits by itself, as backends do, and
    rolls its transactions back first; the next start recovers."""
    admin = await site.connect()
    worker = await start_worker(admin)
    files = site.data_files()
    writer = await park_write(site, "writer")
    busy = await park_busy(site, admin)
    postmaster = site.postmaster_pid()

    os.kill(postmaster, signal.SIGKILL)
    await until_dead(worker, "the worker")
    await loses_connection(busy.task)
    await until_dead(writer.pid, "the backend")
    await until_dead(busy.pid, "the backend")
    assert site.data_files() == files

    site.pg.start()
    admin = await site.reconnect()
    assert await worker_pid(admin) is None
    assert await admin.fetchval("SELECT count(*) FROM lake") == ROWS
    assert await tagged(admin, "writer") == 0


# ---------------------------------------------------------------------------
# Orphaned files


async def test_orphan_cleanup_spares_other_databases(site):
    admin = await site.connect()
    other_db = f"{site.db}_other"
    site.psql(f"CREATE DATABASE {other_db}", db="postgres")
    try:
        site.psql(
            "CREATE EXTENSION pg_ducklake",
            "CALL ducklake.set_option('data_inlining_row_limit', 0)",
            "CREATE TABLE t (i int) USING ducklake",
            "INSERT INTO t SELECT g FROM generate_series(1, 100) g",
            db=other_db,
        )
        site.psql("SELECT * FROM ducklake.cleanup_orphaned_files()")
        assert await admin.fetchval(INTACT) == ROWS
        assert site.psql("SELECT sum(i) FROM t", db=other_db).strip() == "5050"
    finally:
        site.psql(f"DROP DATABASE {other_db} WITH (FORCE)", db="postgres")
