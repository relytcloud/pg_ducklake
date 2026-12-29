# Access Control for DuckLake Tables

DuckLake tables are exposed through a PostgreSQL table access method, so they
have owners and `GRANT`/`REVOKE` like any table. Only part of that is enforced
today: PostgreSQL checks ownership for DDL and the `INSERT` privilege, while
`SELECT`, `UPDATE` and `DELETE` run in DuckDB without a table-level check.

In practice there are two levels of access:

- A role that is **not** a member of one of the predefined roles cannot use
  DuckLake at all.
- A role that **is** a member can read and modify the rows of every DuckLake
  table of the database, and can read and write files on the database server
  (see [Server files](#server-files)). Treat membership in any of the three
  roles as trusted access.

See also the upstream
[DuckLake Access Control guide](https://ducklake.select/docs/stable/duckdb/guides/access_control).

## What Is Enforced

| Check | Mechanism |
|---|---|
| Any use of DuckLake | Privileges on the metadata tables in schema `ducklake`, which the predefined roles hold. Without them every statement fails with `permission denied for table ducklake_metadata` |
| DDL (`ALTER TABLE`, `DROP TABLE`) | PostgreSQL ownership check |
| `VACUUM` | PostgreSQL ownership check (`VACUUM` is a no-op on DuckLake tables) |
| `INSERT` target and source privileges | Checked by PostgreSQL, including the source relations of `INSERT ... SELECT`, cached plans and role changes |
| `INSERT` whose source has row-level security | Rejected: DuckDB cannot apply the source's policies |
| `ducklake.flush_volatile_buffer()` | Table owner only |
| `ducklake.query()`, `ducklake.raw_query()`, `ducklake.worker_stats()` | `EXECUTE` is granted to `ducklake_superuser` only |
| `COPY ... TO/FROM '<server file>'` | PostgreSQL's own check (`pg_read_server_files` / `pg_write_server_files`) |
| `CREATE SERVER` on `ducklake_fdw` or `ducklake_secret` | `USAGE` on the foreign-data wrapper, which only superusers have by default |

## Known Gaps

| Gap | Cause |
|---|---|
| `SELECT`, `UPDATE` and `DELETE` ignore table privileges, column privileges and row-level security | `pgddb::PlanNode()` sets `permInfos = NULL` in the plan, so the executor checks nothing, and the worker reads DuckLake data without consulting PostgreSQL privileges |
| `ducklake.time_travel()` ignores table privileges | The table is an argument, not a range table entry |
| Server files can be read and written | See [Server files](#server-files) |
| `ducklake_reader` members can change the catalog | All three roles have full privileges on the metadata tables (the worker reads and writes them as the calling role), so a reader can call `ducklake.set_option()` or modify the metadata tables directly |
| `ducklake_writer` members cannot `UPDATE` or `DELETE` rows that are stored in data files | The statement fails at commit with `permission denied for schema ducklake`; rows that are still inlined can be changed |
| A table becomes unreadable for the other roles after a `ducklake_superuser` member deletes from it | The table that records inlined deletes is created by, and owned by, that member; the default privileges of the schema only cover tables created by the role that installed the extension. Reads then fail with `permission denied for table ducklake_inlined_delete_<n>` until its owner grants access |

`INSERT` is the exception because pg_ducklake validates it itself, before
planning and again at execution for cached plans.

## Server files

DuckDB runs in a background worker under the operating system user of the
PostgreSQL server, and pg_ducklake does not restrict its file access.
Membership in `pg_read_server_files` or `pg_write_server_files` is neither
required nor checked. A role that can use DuckLake can therefore:

- read any file the server user can read, with `ducklake.read_csv()` or
  `ducklake.read_parquet()`, including the data files of other tables and
  files in the data directory;
- write a DuckDB database file to any path the server user can write, with
  `CALL ducklake.freeze('<path>')`.

Members of `ducklake_superuser` can in addition run arbitrary DuckDB SQL
(`ducklake.raw_query()`, `ducklake.query()`), which includes `COPY ... TO` a
file, and can place table data anywhere with `ducklake.default_table_path` or
`WITH (ducklake.table_path = ...)`.

Only grant the predefined roles to users who may act on the server's files.

## State Shared by All Backends

Every backend of a database uses the same DuckDB engine (see
[shared_worker.md](shared_worker.md)). Session settings, variables, temporary
objects and the cached view of the DuckLake catalog are per backend; the
following are shared by all backends and all roles of the database:

- **Secrets.** Each server on the `ducklake_secret` wrapper becomes one DuckDB
  secret that every backend uses. Its credentials are taken from the user
  mapping of the bootstrap superuser, or else from the `PUBLIC` mapping;
  mappings of other roles are ignored. `ducklake.create_s3_secret()` and
  `ducklake.create_azure_secret()` create the mapping for the calling role, so
  call them as the bootstrap superuser or create a `PUBLIC` mapping yourself.
  Secrets created with `ducklake.raw_query('CREATE SECRET ...')` are shared
  the same way.
- **Attached databases.** A database attached with
  `ducklake.raw_query('ATTACH ...')` is visible to every backend, and any
  member of `ducklake_superuser` can detach it. The catalogs behind
  `ducklake_fdw` servers are attached once and shared as well; a server
  defined with `dbname` connects with the name of the role whose statement
  attached it first.

## Predefined Roles

pg_ducklake creates three group roles (`NOLOGIN`) when the extension is
installed:

| Role | GUC | Intended access |
|---|---|---|
| `ducklake_superuser` | `ducklake.superuser_role` | DDL and DML on DuckLake tables, arbitrary DuckDB SQL |
| `ducklake_writer` | `ducklake.writer_role` | DML on DuckLake tables |
| `ducklake_reader` | `ducklake.reader_role` | `SELECT` on DuckLake tables |

The role names are set in `postgresql.conf` before `CREATE EXTENSION`; an
empty name skips that role.

All three roles get every privilege on the tables and sequences of the
`ducklake` metadata schema. `ducklake_superuser` also has `CREATE` on that
schema, because DDL creates the inlined data tables there. The difference
between the roles is otherwise only what you grant them on your tables, and of
those grants only `INSERT` is enforced (see [Known Gaps](#known-gaps)).

### Usage

Create login users as members of the appropriate role:

```sql
CREATE USER lake_admin IN ROLE ducklake_superuser;
CREATE USER lake_writer IN ROLE ducklake_writer;
CREATE USER lake_reader IN ROLE ducklake_reader;
```

Then grant privileges on individual tables to the roles:

```sql
GRANT ALL ON TABLE my_table TO ducklake_superuser;
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE my_table TO ducklake_writer;
GRANT SELECT ON TABLE my_table TO ducklake_reader;
```

`INSERT` grants are enforced. `SELECT`, `UPDATE` and `DELETE` grants document
the intent and take effect once those statements are checked.

## Regression Test

`test/regression/sql/access_control.sql` verifies the `INSERT` enforcement and
the `SELECT`/`UPDATE`/`DELETE` gaps.

## References

- [DuckLake Access Control guide](https://ducklake.select/docs/stable/duckdb/guides/access_control) -- DuckLake's native ACL model
- `pg_ducklake/src/pgddb/pgddb_planner.cpp` -- `check_view_perms_recursive()` and `pgddb::PlanNode()`
