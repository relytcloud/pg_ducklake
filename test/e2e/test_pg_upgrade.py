# pg_upgrade of a cluster with pg_ducklake installed. The restore creates the objects of the extension one by
# one in a server in binary upgrade mode, where pg_ducklake has to stand down.

import pytest

from conftest import PgCluster, run

SOURCE = (
    "CREATE EXTENSION pg_ducklake",
    "CREATE SCHEMA app",
    "CREATE TABLE app.t (id serial PRIMARY KEY, val text)",
    "INSERT INTO app.t (val) VALUES ('one'), ('two')",
    "CREATE MATERIALIZED VIEW app.mv AS SELECT count(*) AS c FROM app.t",
    # Objects that use types, functions and servers of pg_ducklake
    "CREATE VIEW app.sub AS SELECT r['a']::int AS a FROM ducklake.query($$ SELECT 42 AS a $$) r",
    "CREATE VIEW app.nested AS SELECT r['m']['k']::int AS k "
    "FROM ducklake.query($$ SELECT MAP {'k': 42} AS m $$) r",
    "CREATE SERVER up_s3 TYPE 's3' FOREIGN DATA WRAPPER ducklake_secret OPTIONS (scope 's3://bucket')",
    "CREATE USER MAPPING FOR PUBLIC SERVER up_s3 OPTIONS (key_id 'my key', secret 'my secret')",
)

CONTENT = (
    "SELECT * FROM app.t ORDER BY id",
    "SELECT * FROM app.mv",
    "SELECT * FROM app.sub",
    "SELECT * FROM app.nested",
    "SELECT srvname, srvtype, srvoptions FROM pg_foreign_server ORDER BY srvname",
    "SELECT srvname, umoptions FROM pg_user_mappings ORDER BY srvname",
    "SELECT r['name'], r['type'] FROM ducklake.query($$ FROM duckdb_secrets() $$) r",
    "SELECT pg_get_viewdef('app.sub'::regclass)",
    "SELECT extversion FROM pg_extension WHERE extname = 'pg_ducklake'",
)


@pytest.fixture
def clusters(tmp_path):
    old = PgCluster(tmp_path / "old")
    new = PgCluster(tmp_path / "new")
    try:
        for pg in (old, new):
            pg.initdb()
        old.start()
        yield old, new
    finally:
        for pg in (old, new):
            pg.stop()
            pg.port_lock.release()


@pytest.mark.timeout(180)
def test_pg_upgrade(clusters, tmp_path):
    old, new = clusters
    old.psql("postgres", *SOURCE)
    expected = [old.psql("postgres", query) for query in CONTENT]
    assert expected[2] == "42\n"

    old.stop()
    # pg_upgrade writes its output files to the current directory. The sockets
    # can't be there, because the path would be too long.
    run(
        [
            old.bin("pg_upgrade"),
            *("--old-bindir", old.bindir),
            *("--new-bindir", new.bindir),
            *("--old-datadir", old.pgdata),
            *("--new-datadir", new.pgdata),
            *("--old-port", old.port),
            *("--new-port", new.port),
            *("--socketdir", "/tmp"),
            *("--username", "postgres"),
        ],
        cwd=tmp_path,
        env=old.subprocess_env(),
    )
    new.start()

    assert [new.psql("postgres", query) for query in CONTENT] == expected
    # The upgraded extension is fully functional
    assert (
        new.psql(
            "postgres",
            "CREATE TABLE app.lake USING ducklake AS SELECT * FROM app.t",
            "SELECT count(*) FROM app.lake",
        )
        == "2\n"
    )
    new.assert_no_crash()
