# Many backends dispatching to one shared duckdb worker at the same time.

import asyncio

import asyncpg

READERS = 6
ROUNDS = 5
ROWS_PER_WRITE = 100


async def connect(cluster, db):
    return await asyncpg.connect(
        host=cluster.host, port=cluster.port, user="postgres", database=db
    )


async def test_concurrent_readers(cluster, db):
    writer = await connect(cluster, db)
    await writer.execute("CREATE TABLE t (i int, s text) USING ducklake")
    await writer.execute(
        "INSERT INTO t SELECT g, 'row' || g FROM generate_series(1, 10000) g"
    )
    readers = [await connect(cluster, db) for _ in range(READERS)]
    try:
        before = await writer.fetchval(
            "SELECT coalesce(total_sessions, 0) FROM ducklake.worker_stats()"
        )

        async def read(conn, lower):
            rows = await conn.fetch(
                "SELECT count(*), min(i), min(s) FROM t WHERE i > $1", lower
            )
            return tuple(rows[0])

        for _ in range(ROUNDS):
            results = await asyncio.gather(
                *(read(conn, k * 1000) for k, conn in enumerate(readers))
            )
            for k, (count, lowest, smallest) in enumerate(results):
                expected = range(k * 1000 + 1, 10001)
                assert count == len(expected)
                assert lowest == expected[0]
                assert smallest == min(f"row{i}" for i in expected)

        after = await writer.fetchval(
            "SELECT total_sessions FROM ducklake.worker_stats()"
        )
        # Planning a query and running it are separate worker sessions.
        assert after - before >= READERS * ROUNDS
    finally:
        for conn in readers:
            await conn.close()
        await writer.close()


async def test_readers_see_whole_commits(cluster, db):
    writer = await connect(cluster, db)
    await writer.execute("CREATE TABLE t (i int) USING ducklake")
    readers = [await connect(cluster, db) for _ in range(READERS)]
    stop = asyncio.Event()
    try:

        async def write():
            for _ in range(ROUNDS):
                await writer.execute(
                    f"INSERT INTO t SELECT g FROM generate_series(1, {ROWS_PER_WRITE}) g"
                )
            stop.set()

        async def read(conn):
            seen = 0
            while not stop.is_set():
                count = await conn.fetchval("SELECT count(*) FROM t")
                assert count % ROWS_PER_WRITE == 0, count
                assert count >= seen, (count, seen)
                seen = count
            return seen

        results = await asyncio.gather(write(), *(read(conn) for conn in readers))
        final = await readers[0].fetchval("SELECT count(*) FROM t")
        assert final == ROUNDS * ROWS_PER_WRITE
        assert all(seen <= final for seen in results[1:])
    finally:
        for conn in readers:
            await conn.close()
        await writer.close()


ARENA = {
    "ducklake.worker_page_size": "'64kB'",
    "ducklake.worker_arena_pages": "16",
    "ducklake.max_worker_sessions": "4",
}
HEAP_ROWS = 60000


async def restart_worker(conn, arena_pages):
    """Restarts the database's worker until it runs with `arena_pages` pages."""
    for _ in range(100):
        await conn.execute(
            "SELECT pg_terminate_backend(worker_pid) FROM ducklake.worker_stats()"
        )
        while await conn.fetchval("SELECT worker_pid FROM ducklake.worker_stats()"):
            await asyncio.sleep(0.01)
        await conn.fetchval("SELECT count(*) FROM lake WHERE i = 1")
        if (
            await conn.fetchval("SELECT arena_pages FROM ducklake.worker_stats()")
            == arena_pages
        ):
            return
        await asyncio.sleep(0.1)
    raise AssertionError(f"the worker did not start with {arena_pages} arena pages")


async def test_scans_and_results_share_a_small_arena(cluster, db):
    """Scans whose requests lend several pages and large results, more of them
    than the worker has sessions, all complete in a 16-page arena."""
    admin = await connect(cluster, db)
    conns = [await connect(cluster, db) for _ in range(8)]
    try:
        await admin.execute("CREATE TABLE lake (i int, s text) USING ducklake")
        await admin.execute(
            f"INSERT INTO lake SELECT g, repeat('l', 100) FROM generate_series(1, {HEAP_ROWS}) g"
        )
        await admin.execute("CREATE TABLE heap (i int, s text)")
        await admin.execute(
            f"INSERT INTO heap SELECT g, repeat('h', 100) FROM generate_series(1, {HEAP_ROWS}) g"
        )
        for name, value in ARENA.items():
            await admin.execute(f"ALTER SYSTEM SET {name} = {value}")
        await admin.execute("SELECT pg_reload_conf()")
        await restart_worker(admin, 16)
        before = await admin.fetchrow(
            "SELECT page_requests, lent_pages FROM ducklake.worker_stats()"
        )

        total = HEAP_ROWS * (HEAP_ROWS + 1) // 2

        async def scan(conn, k):
            queries = [
                "SELECT count(*), count(DISTINCT h.i) FROM heap h, lake l WHERE l.i = 1",
                "SELECT count(*), count(DISTINCT i) FROM (SELECT h.i FROM heap h, lake l"
                " WHERE l.i = 1 ORDER BY h.s, h.i DESC) q",
                "SELECT count(*), count(DISTINCT a.i) FROM heap a JOIN heap b USING (i), lake l"
                " WHERE l.i = 1",
            ]
            for round in range(ROUNDS):
                row = await conn.fetchrow(queries[(k + round) % len(queries)])
                assert tuple(row) == (HEAP_ROWS, HEAP_ROWS)

        async def fetch(conn):
            for _ in range(ROUNDS):
                rows = await conn.fetch("SELECT i, s FROM lake")
                assert len(rows) == HEAP_ROWS
                assert sum(r[0] for r in rows) == total

        await asyncio.wait_for(
            asyncio.gather(
                *(scan(conn, k) for k, conn in enumerate(conns[:4])),
                *(fetch(conn) for conn in conns[4:]),
            ),
            timeout=300,
        )

        after = await admin.fetchrow(
            "SELECT page_requests, lent_pages FROM ducklake.worker_stats()"
        )
        assert after["page_requests"] > before["page_requests"]
        assert after["lent_pages"] > after["page_requests"] - before["page_requests"]
        for _ in range(1000):
            stats = await admin.fetchrow(
                "SELECT active_sessions, free_arena_pages, arena_pages"
                " FROM ducklake.worker_stats()"
            )
            if stats[0] == 0 and stats[1] == stats[2]:
                break
            await asyncio.sleep(0.01)
        assert stats[0] == 0 and stats[1] == stats[2], tuple(stats)
    finally:
        for name in ARENA:
            await admin.execute(f"ALTER SYSTEM RESET {name}")
        await admin.execute("SELECT pg_reload_conf()")
        for conn in conns:
            await conn.close()
        await admin.close()
