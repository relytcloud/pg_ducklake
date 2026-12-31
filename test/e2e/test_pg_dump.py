# pg_dump of a database with DuckLake tables, restored into another database. The DuckLake catalog is not
# dumped: the restore creates the tables in the catalog of the target and loads their rows again.

import subprocess
import uuid

import pytest

from conftest import capture, run

SOURCE = (
    "CALL ducklake.set_option('data_inlining_row_limit', 10)",
    "CREATE TABLE small (id int, name text, amount numeric(10,2)) USING ducklake",
    "INSERT INTO small VALUES (1, 'a', 1.50), (2, NULL, 2.50)",
    "CREATE TABLE big (id int, t text) USING ducklake",
    "INSERT INTO big SELECT g, 'row ' || g FROM generate_series(1, 1000) g",
    "CREATE SCHEMA s2",
    'CREATE TABLE s2."Mixed" ("Id" int, v text) USING ducklake',
    "INSERT INTO s2.\"Mixed\" VALUES (7, 'seven')",
    "CREATE TABLE sorted (k int, v text) USING ducklake",
    "CREATE INDEX sorted_idx ON sorted USING ducklake_sorted (k DESC)",
    "INSERT INTO sorted VALUES (1, 'x')",
    "CREATE TABLE heap_t (id int PRIMARY KEY, v text)",
    "INSERT INTO heap_t VALUES (1, 'heap')",
    "CREATE VIEW small_names AS SELECT id, name FROM small",
    "COMMENT ON TABLE small IS 'a comment'",
)

CONTENT = (
    "SELECT count(*), sum(id) FROM big",
    "SELECT * FROM small ORDER BY id",
    'SELECT * FROM s2."Mixed"',
    "SELECT * FROM sorted",
    "SELECT * FROM heap_t",
    "SELECT * FROM small_names ORDER BY id",
    "SELECT obj_description('small'::regclass)",
    "SELECT expression, sort_direction FROM ducklake.ducklake_sort_expression",
    "SELECT c.relname, a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam "
    "WHERE c.relkind = 'r' AND c.relnamespace IN ('public'::regnamespace, 's2'::regnamespace) ORDER BY 1",
)


@pytest.fixture
def empty_db(cluster):
    name = f"e2e_{uuid.uuid4().hex[:10]}"
    cluster.psql("postgres", f"CREATE DATABASE {name}")
    yield name
    cluster.psql("postgres", f"DROP DATABASE {name} WITH (FORCE)")


def dump(cluster, dbname, *options):
    return capture(
        [cluster.bin("pg_dump"), "-h", cluster.host, "-p", cluster.port, "-U", "postgres", *options, dbname],
        env=cluster.subprocess_env(),
    )


def restore(cluster, dbname, script):
    run(
        [cluster.bin("psql"), "-X", "-q", "-v", "ON_ERROR_STOP=1", "-h", cluster.host, "-p", cluster.port,
         "-U", "postgres", "-d", dbname],
        input=script,
        stdout=subprocess.DEVNULL,
        env=cluster.subprocess_env(),
    )


def test_dump_restore(cluster, db, empty_db):
    cluster.psql(db, *SOURCE)
    # COPY FROM STDIN into a DuckLake table needs data inlining, which is an option of the target's catalog.
    cluster.psql(
        empty_db,
        "CREATE EXTENSION pg_ducklake",
        "CALL ducklake.set_option('data_inlining_row_limit', 10)",
    )
    # The inlined data tables belong to the catalog of the source, and ownership of a DuckLake table
    # cannot be changed.
    script = dump(cluster, db, "--no-owner", "--exclude-table", "ducklake.ducklake_inlined_data_*")
    assert "SET default_table_access_method = ducklake;" in script
    restore(cluster, empty_db, script)
    assert cluster.psql(empty_db, *CONTENT) == cluster.psql(db, *CONTENT)


@pytest.mark.xfail(
    strict=True,
    reason=(
        "a plain pg_dump | psql does not restore DuckLake tables yet: ALTER TABLE ... OWNER TO is rejected "
        "for them, COPY FROM STDIN needs data_inlining_row_limit set in the target's catalog before the "
        "dump creates it, and the dump carries the source's ducklake.ducklake_inlined_data_* tables, whose "
        "names the target's catalog then reuses for other tables"
    ),
)
def test_plain_dump_restore(cluster, db, empty_db):
    cluster.psql(db, *SOURCE)
    restore(cluster, empty_db, dump(cluster, db))
    assert cluster.psql(empty_db, *CONTENT) == cluster.psql(db, *CONTENT)
