# Where a database stores its data files, and what the other databases of the
# cluster may do there: every database has the directory pg_ducklake/<its oid>
# below the PostgreSQL data directory. Catalogs created before that share
# pg_ducklake itself, and a database copied from a template shares the
# directory of its template.

import os
import shutil
import uuid
from pathlib import Path

import asyncpg
import pytest

pytestmark = pytest.mark.timeout(120)

ROWS = 100
# Reads the data files: a plain count(*) is answered from the catalog.
EVEN = "SELECT count(*) FROM t WHERE i % 2 = 0"
ORPHANS = "SELECT count(*) FROM ducklake.cleanup_orphaned_files()"
SHARED = "55000"
DENIED = "42501"


class Databases:
    def __init__(self, cluster):
        self.cluster = cluster
        self.root = Path(cluster.pgdata) / "pg_ducklake"
        self.tag = uuid.uuid4().hex[:8]
        self.names = []
        self.conns = []
        self.member = f"dp_member_{self.tag}"
        cluster.psql("postgres", f"CREATE ROLE {self.member} LOGIN")

    def create(self, name, legacy=False, template=None):
        """A database with a DuckLake table `t` whose rows are in data files."""
        name = f"dp_{name}_{self.tag}"
        self.names.append(name)
        if template:
            # The worker of the template keeps a connection to it.
            self.cluster.psql(
                template,
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
                " WHERE datname = current_database() AND pid <> pg_backend_pid()",
            )
            self.cluster.psql(
                "postgres", f"CREATE DATABASE {name} TEMPLATE {template} STRATEGY file_copy"
            )
            return name
        self.cluster.psql("postgres", f"CREATE DATABASE {name}")
        setup = ["CREATE EXTENSION pg_ducklake"]
        if legacy:
            # What CREATE EXTENSION stored before each database had its own directory.
            setup += [
                "UPDATE ducklake.ducklake_metadata"
                " SET value = current_setting('data_directory') || '/pg_ducklake/'"
                " WHERE key = 'data_path'",
                "CALL ducklake.recycle_ddb()",
            ]
        setup += [
            "CALL ducklake.set_option('data_inlining_row_limit', 0)",
            "CREATE TABLE t (i int) USING ducklake",
            f"INSERT INTO t SELECT g FROM generate_series(1, {ROWS}) g",
            f"GRANT ducklake_superuser TO {self.member}",
            f"GRANT ALL ON ALL TABLES IN SCHEMA ducklake TO {self.member}",
            f"GRANT ALL ON ALL SEQUENCES IN SCHEMA ducklake TO {self.member}",
            f"GRANT ALL ON t TO {self.member}",
        ]
        self.cluster.psql(name, *setup)
        return name

    def drop(self, name):
        self.cluster.psql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")

    async def connect(self, db, member=False):
        conn = await asyncpg.connect(
            host=self.cluster.host,
            port=self.cluster.port,
            user=self.member if member else "postgres",
            database=db,
        )
        self.conns.append(conn)
        return conn

    def oid(self, db):
        return self.cluster.psql(
            "postgres", f"SELECT oid FROM pg_database WHERE datname = '{db}'"
        ).strip()

    def directory(self, db):
        return self.root / self.oid(db)

    def data_path(self, db):
        return self.cluster.psql(
            db, "SELECT value FROM ducklake.ducklake_metadata WHERE key = 'data_path'"
        ).strip()

    def files(self, db):
        """The data files of table t."""
        table_dir = Path(self.data_path(db)) / "public" / "t"
        return sorted(table_dir.glob("*.parquet"))

    def plant_orphan(self, db):
        """A file in the table's directory that the catalog does not know."""
        source = self.files(db)[0]
        orphan = source.with_name(f"orphan-{uuid.uuid4().hex[:8]}.parquet")
        shutil.copy(source, orphan)
        return orphan


@pytest.fixture
async def dbs(cluster):
    if os.environ.get("E2E_PG_HOST"):
        pytest.skip("needs the data directory of the cluster")
    databases = Databases(cluster)
    yield databases
    for conn in databases.conns:
        conn.terminate()
    for name in reversed(databases.names):
        databases.drop(name)
    cluster.psql("postgres", f"DROP ROLE {databases.member}")


def read(path):
    return f"SELECT count(*) FROM ducklake.read_parquet('{path}')"


async def fails(awaitable, sqlstate, message):
    with pytest.raises(asyncpg.PostgresError) as error:
        await awaitable
    assert (error.value.sqlstate, message in str(error.value)) == (sqlstate, True), (
        error.value.sqlstate,
        str(error.value),
    )


async def test_databases_side_by_side(dbs):
    """Each database stores its files in its own directory, cleans up there
    only, and its roles do not reach the files of the other."""
    a, b = dbs.create("a"), dbs.create("b")
    for db in (a, b):
        assert dbs.data_path(db) == f"{dbs.directory(db)}/"
        assert len(dbs.files(db)) == 1
        assert dbs.directory(db) in dbs.files(db)[0].parents
    orphan_a, orphan_b = dbs.plant_orphan(a), dbs.plant_orphan(b)

    admin_a = await dbs.connect(a)
    assert await admin_a.fetchval(ORPHANS) == 1
    assert not orphan_a.exists() and orphan_b.exists()
    admin_b = await dbs.connect(b)
    assert await admin_b.fetchval(EVEN) == ROWS // 2
    assert await admin_b.fetchval(ORPHANS) == 1
    assert await admin_a.fetchval(EVEN) == ROWS // 2

    member = await dbs.connect(a, member=True)
    assert await member.fetchval(EVEN) == ROWS // 2
    assert await member.fetchval(read(str(dbs.files(a)[0]))) == ROWS
    await fails(member.fetchval(read(str(dbs.files(b)[0]))), DENIED, "permission denied")
    await fails(
        member.fetchval(read(f"{dbs.root}/{dbs.oid(a)}/../{dbs.oid(b)}/public/t/*.parquet")),
        DENIED,
        "permission denied",
    )
    # The role with the file roles reads any file, as before.
    assert await admin_a.fetchval(read(str(dbs.files(b)[0]))) == ROWS


async def test_catalog_in_the_shared_directory(dbs):
    """A catalog whose data path is the directory all databases shared keeps
    its files there. Its orphan cleanup refuses to run next to other databases:
    their files look like orphans to it."""
    legacy, other = dbs.create("legacy", legacy=True), dbs.create("other")
    assert dbs.data_path(legacy) == f"{dbs.root}/"
    assert dbs.files(legacy)[0].parent == dbs.root / "public" / "t"
    orphan = dbs.plant_orphan(legacy)

    admin = await dbs.connect(legacy)
    await admin.execute(f"INSERT INTO t SELECT g FROM generate_series(1, {ROWS}) g")
    assert await admin.fetchval(EVEN) == ROWS
    await fails(admin.fetchval(ORPHANS), SHARED, "may store files there too")
    assert orphan.exists()
    listed = await admin.fetch(
        "SELECT r['path']::text AS path FROM ducklake.query($$SELECT * FROM"
        " ducklake_delete_orphaned_files('pgducklake', cleanup_all => true, dry_run => true)$$) r"
    )
    # The files of the other database are among what it would have deleted.
    paths = {row["path"] for row in listed}
    assert str(orphan) in paths and str(dbs.files(other)[0]) in paths
    # Files the catalog itself scheduled for deletion are deleted as before.
    await admin.execute("SELECT * FROM ducklake.cleanup_old_files()")

    # Roles without file roles use the shared directory, not the others below it.
    member = await dbs.connect(legacy, member=True)
    assert await member.fetchval(EVEN) == ROWS
    await member.execute("INSERT INTO t VALUES (1)")
    assert await member.fetchval(read(str(orphan))) == ROWS
    await fails(member.fetchval(read(str(dbs.files(other)[0]))), DENIED, "permission denied")
    # A database with its own directory does not reach into the shared one.
    outsider = await dbs.connect(other, member=True)
    await fails(outsider.fetchval(read(str(orphan))), DENIED, "permission denied")

    other_admin = await dbs.connect(other)
    assert await other_admin.fetchval(EVEN) == ROWS // 2
    assert await other_admin.fetchval(ORPHANS) == 0
    assert orphan.exists()


async def test_database_copied_from_a_template(dbs):
    """The copy's catalog points at the directory of its template, so the two
    share data files: neither deletes orphaned files while the other exists."""
    template = dbs.create("template")
    copy = dbs.create("copy", template=template)
    assert dbs.data_path(copy) == f"{dbs.directory(template)}/"

    copy_admin = await dbs.connect(copy)
    assert await copy_admin.fetchval(EVEN) == ROWS // 2
    await copy_admin.execute(f"INSERT INTO t SELECT g FROM generate_series(1, {ROWS}) g")
    written = set(dbs.files(copy))
    assert len(written) == 2
    await fails(copy_admin.fetchval(ORPHANS), SHARED, f'database "{template}"')

    # To the template the copy's new file is unknown.
    template_admin = await dbs.connect(template)
    await fails(template_admin.fetchval(ORPHANS), SHARED, f'database "{copy}"')
    assert set(dbs.files(copy)) == written
    assert await copy_admin.fetchval(EVEN) == ROWS
    assert await template_admin.fetchval(EVEN) == ROWS // 2

    # The template's directory is not a data directory of the copy.
    member = await dbs.connect(copy, member=True)
    await fails(member.fetchval(EVEN), DENIED, "permission denied")

    # Without the copy its file is an orphan of the template's directory.
    for conn in (copy_admin, member):
        conn.terminate()
    dbs.drop(copy)
    assert await template_admin.fetchval(ORPHANS) == 1
    assert len(dbs.files(template)) == 1
    assert await template_admin.fetchval(EVEN) == ROWS // 2
