# Filters that DuckDB pushes down to the scan of a PostgreSQL table with a collation.

import asyncpg
import pytest


async def connect(cluster, db):
    return await asyncpg.connect(
        host=cluster.host, port=cluster.port, user="postgres", database=db
    )


@pytest.mark.parametrize("column_type", ["text", "varchar", "char(4)"])
async def test_text_join_filter_collation(cluster, db, column_type):
    conn = await connect(cluster, db)
    try:
        if not await conn.fetchval(
            "SELECT EXISTS (SELECT FROM pg_collation WHERE collprovider = 'i')"
        ):
            pytest.skip("Postgres was built without ICU collations")

        # DuckDB only uses bounds for a join with more distinct keys than its
        # dynamic_or_filter_threshold (50), for fewer keys it uses an IN list.
        await conn.execute(
            "CREATE COLLATION scan_order (provider = icu, locale = 'en')"
        )
        await conn.execute(
            f'CREATE TABLE probe_keys ("join key" {column_type} COLLATE scan_order)'
        )
        await conn.execute(
            "INSERT INTO probe_keys SELECT prefix || n "
            "FROM (VALUES ('Z'), ('a'), ('A'), ('z')) prefixes(prefix), "
            "generate_series(100, 199) n"
        )
        await conn.execute("INSERT INTO probe_keys VALUES (NULL)")
        await conn.execute('CREATE TABLE build_keys ("join key" text) USING ducklake')
        await conn.execute(
            "INSERT INTO build_keys SELECT prefix || n "
            "FROM (VALUES ('Z'), ('a')) prefixes(prefix), generate_series(100, 199) n"
        )
        await conn.execute("INSERT INTO build_keys VALUES (NULL)")
        await conn.execute("ANALYZE probe_keys")

        # The byte-order bounds Z100..a199 are reversed in this collation. Applying
        # them in Postgres discards every matching row before DuckDB can join it.
        assert await conn.fetchval(
            "SELECT 'Z100' COLLATE scan_order > 'a199' COLLATE scan_order"
        )
        queries = [
            'SELECT count(*) FROM probe_keys p JOIN build_keys b USING ("join key")',
            'SELECT count(*) FROM probe_keys p WHERE "join key" IN '
            '(SELECT "join key" FROM build_keys)',
            "SELECT count(*) FROM probe_keys p LEFT JOIN build_keys b "
            'USING ("join key") WHERE b."join key" IS NOT NULL',
        ]
        for query in queries:
            assert await conn.fetchval(query) == 200

        # Only the optional bounds that DuckDB makes need byte ordering. A filter
        # from the user's SQL keeps the collation of the column.
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM probe_keys p, build_keys b "
                "WHERE p.\"join key\" >= 'Z100' AND p.\"join key\" <= 'a199' "
                "AND b.\"join key\" = 'Z100'"
            )
            == 0
        )
    finally:
        await conn.close()


@pytest.mark.parametrize("collation", ["C", "POSIX"])
async def test_text_join_filter_byte_ordered_column(cluster, db, collation):
    conn = await connect(cluster, db)
    try:
        await conn.execute(f'CREATE TABLE probe_keys (k text COLLATE "{collation}")')
        await conn.execute(
            "INSERT INTO probe_keys SELECT prefix || n "
            "FROM (VALUES ('Z'), ('a'), ('A'), ('z')) prefixes(prefix), "
            "generate_series(100, 199) n"
        )
        await conn.execute("CREATE TABLE build_keys (k text) USING ducklake")
        await conn.execute(
            "INSERT INTO build_keys SELECT prefix || n "
            "FROM (VALUES ('Z'), ('a')) prefixes(prefix), generate_series(100, 199) n"
        )
        await conn.execute("ANALYZE probe_keys")
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM probe_keys JOIN build_keys USING (k)"
            )
            == 200
        )
    finally:
        await conn.close()


async def test_text_join_filter_collation_cte(cluster, db):
    """The join filters of all uses of a CTE are combined with OR"""
    conn = await connect(cluster, db)
    try:
        if not await conn.fetchval(
            "SELECT EXISTS (SELECT FROM pg_collation WHERE collprovider = 'i')"
        ):
            pytest.skip("Postgres was built without ICU collations")

        await conn.execute(
            "CREATE COLLATION scan_order (provider = icu, locale = 'en')"
        )
        await conn.execute("CREATE TABLE probe_keys (k text COLLATE scan_order)")
        await conn.execute(
            "INSERT INTO probe_keys SELECT prefix || n "
            "FROM (VALUES ('A'), ('Z'), ('a'), ('z')) prefixes(prefix), "
            "generate_series(100, 299) n, generate_series(1, 10)"
        )
        # More keys than dynamic_or_filter_threshold (50), so that DuckDB uses
        # bounds. They are reversed in this collation.
        for table, start in (("build_keys1", 100), ("build_keys2", 150)):
            await conn.execute(f"CREATE TABLE {table} (k text) USING ducklake")
            await conn.execute(
                f"INSERT INTO {table} SELECT DISTINCT k FROM probe_keys "
                "WHERE left(k, 1) IN ('Z', 'a') "
                f"AND substr(k, 2)::int BETWEEN {start} AND {start + 99}"
            )
        await conn.execute("ANALYZE probe_keys")

        rows = await conn.fetch(
            """
            WITH c AS MATERIALIZED (SELECT k FROM probe_keys)
            SELECT count(*) FROM c WHERE k IN (SELECT k FROM build_keys1)
            UNION ALL
            SELECT count(*) FROM c WHERE k IN (SELECT k FROM build_keys2)
            """
        )
        assert [row[0] for row in rows] == [2000, 2000]
    finally:
        await conn.close()
