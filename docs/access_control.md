# Access Control for DuckLake Tables

DuckLake tables are exposed through a PostgreSQL table access method, so they
have owners and `GRANT`/`REVOKE` like any table. Only part of that is enforced
today: PostgreSQL checks ownership for DDL and the `INSERT` privilege, while
`SELECT`, `UPDATE` and `DELETE` run in DuckDB without a table-level check.

In practice there are two levels of access:

- A role that is **not** a member of one of the predefined roles cannot use
  DuckLake at all.
- A role that **is** a member can read and modify the rows of every DuckLake
  table of the database. Treat membership in any of the three roles as trusted
  access to the lake.

Files on the database server are a separate matter: outside the DuckLake data
directories a member reads and writes them only with PostgreSQL's
`pg_read_server_files` and `pg_write_server_files` roles (see
[Server files](#server-files)).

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
| `COPY <table> FROM` | Rejected for tables without a volatile buffer, before any row is read |
| `ducklake.flush_volatile_buffer()` | Table owner only |
| `ducklake.add_data_files()` | `INSERT` on the table; for local files outside the DuckLake data directories also both file roles, because the table may later delete them. Remote files need no other privilege: a role with `INSERT` on one table can hand it, and later have deleted, any object the [secrets](#state-shared-by-all-backends) of the database reach |
| `ducklake.query()`, `ducklake.raw_query()`, `ducklake.worker_stats()` | `EXECUTE` is granted to `ducklake_superuser` only |
| `COPY ... TO/FROM '<server file>'` | PostgreSQL's own check (`pg_read_server_files` / `pg_write_server_files`) |
| Reading or writing a local file through DuckDB | `pg_read_server_files` / `pg_write_server_files` outside the DuckLake data directories, whatever the statement (see [Server files](#server-files)) |
| `ducklake.table_path`, `ducklake.default_table_path`, `ducklake.freeze()`, `frozen_url` with a local path | The same roles, checked when the path is given |
| `ATTACH` of a database file, `INSTALL`, `LOAD` in `ducklake.raw_query()` | Both file roles |
| `CREATE SERVER` on `ducklake_fdw` or `ducklake_secret` | `USAGE` on the foreign-data wrapper, which only superusers have by default |

## Known Gaps

| Gap | Cause |
|---|---|
| `SELECT`, `COPY <table> TO`, `UPDATE` and `DELETE` ignore table privileges, column privileges and row-level security | `pgducklake::PlanNode()` sets `permInfos = NULL` in the plan, so the executor checks nothing, and the worker reads DuckLake data without consulting PostgreSQL privileges |
| `ducklake.time_travel()` ignores table privileges | The table is an argument, not a range table entry |
| `ducklake_reader` members can change the catalog | All three roles have full privileges on the metadata tables (the worker reads and writes them as the calling role), so a reader can call `ducklake.set_option()` or modify the metadata tables directly. This includes the paths stored there: a member can point a table, a data file or a file scheduled for deletion at any local path. Its own statements still cannot use that path, but the statements of a role with file roles and the maintenance worker will (see [Server files](#server-files)) |
| `ducklake_writer` members cannot `UPDATE` or `DELETE` rows that are stored in data files | The statement fails at commit with `permission denied for schema ducklake`; rows that are still inlined can be changed |
| A table becomes unreadable for the other roles after a `ducklake_superuser` member deletes from it | The table that records inlined deletes is created by, and owned by, that member; the default privileges of the schema only cover tables created by the role that installed the extension. Reads then fail with `permission denied for table ducklake_inlined_delete_<n>` until its owner grants access |

`INSERT` is the exception because pg_ducklake validates it itself, before
planning and again at execution for cached plans.

## External DuckDB clients

A DuckDB client that attaches the catalog directly connects as a PostgreSQL
role and needs that role's privileges on the metadata tables, like any other
use of DuckLake; DDL needs `CREATE` on schema `ducklake`, which
`ducklake_superuser` has. When such a client commits DDL, the
[metadata sync](settings.md#ducklakeenable_metadata_sync) runs the matching
`CREATE TABLE ... USING ducklake`, `DROP TABLE` or `CREATE INDEX` in the
client's transaction as that role, with no additional privileges:

- A new table needs `CREATE` on its schema (which `public` does not grant by
  default since PostgreSQL 15), a new schema `CREATE` on the database. The
  table is owned by the connecting role.
- Dropping a table, or setting its sort keys, needs ownership of the
  PostgreSQL table.

Otherwise the commit fails with PostgreSQL's error and DuckLake keeps its
state. This is not a security boundary: `ducklake.enable_metadata_sync` can be
switched off by the connecting role, and the role can change the metadata
tables in any case (see [Known Gaps](#known-gaps)).

## Server files

DuckDB runs in a background worker under the operating system user of the
PostgreSQL server. pg_ducklake replaces the local file system of that engine
with one that checks every file a statement opens, creates, lists, moves or
removes, so the rule is the same for every way a path reaches DuckDB
(`ducklake.read_csv()`, `ducklake.read_parquet()`, `COPY`, `EXPORT DATABASE`,
`read_text()`, `glob()`, selecting from a file name, `file://` URLs, DuckDB
settings that name a file, the data files of a table):

- Below the **DuckLake data directories** every DuckLake role may read and
  write. These are the directory of the database, `pg_ducklake/<database
  oid>` under the PostgreSQL data directory, where its tables are stored
  unless told otherwise, and the directories a superuser lists in
  [`ducklake.allowed_directories`](settings.md#ducklakeallowed_directories).
  The directory of another database is not among them, so a role of one
  database does not read the tables of another by naming their files.
  A database whose catalog still stores its files in `pg_ducklake` itself
  (created by pg_ducklake 1.1 or earlier, see
  [`data_path`](settings.md#data_path)) has that directory as well, without
  the subdirectories that are named like a database oid.
- Anywhere else a statement reads a file only if the role that issued it has
  the privileges of `pg_read_server_files`, and writes, creates, moves or
  removes one only with those of `pg_write_server_files`, like `COPY` with a
  file name. Superusers have both. The role is the current role of the
  statement (`SET ROLE` and `SECURITY DEFINER` count), and a transaction that
  commits or rolls back uses the role of its last statement.

Paths are compared after `..`, relative paths (they start in the PostgreSQL
data directory), `~` and symbolic links are resolved, so neither leads out of
an allowed directory. A denied statement fails with SQLSTATE `42501`:

```
permission denied to read a server file: only roles with privileges of the "pg_read_server_files" role may read files outside the DuckLake data directories (see "ducklake.allowed_directories")
```

A file that is only probed (does a table name denote a file, does a directory
exist) is reported as missing instead.

Remote storage (`s3://`, `gs://`, `az://`, `https://`, ...) is not a server
file: it is governed by the secrets of the database, not by these roles.

### Who decides where table data lives

Naming a local directory for table data is a write to that directory, now or
later. `CREATE TABLE ... WITH (ducklake.table_path = ...)`, a `CREATE TABLE`
while `ducklake.default_table_path` is set and `ducklake.raw_query()` while it
is set therefore fail for a role without `pg_write_server_files` when the path
is local and outside the data directories:

```
ERROR:  permission denied to store table data in a server directory
DETAIL:  Only roles with privileges of the "pg_write_server_files" role may write files outside the DuckLake data directories.
HINT:  A superuser can add a directory to "ducklake.allowed_directories".
```

`ducklake.default_table_path` itself can still be set by anyone; other
statements ignore it. `CALL ducklake.freeze()` checks its output path the same
way, and `CREATE SERVER`/`ALTER SERVER` on `ducklake_fdw` require
`pg_read_server_files` for a local `frozen_url`.

A table that a role with `pg_write_server_files` stored outside the data
directories is readable and writable only for roles with the file roles, until
a superuser adds its directory to `ducklake.allowed_directories`. `count(*)`
and other answers taken from the catalog need no file.

### What does not go through the file check

- **Database files.** DuckDB opens an attached database file outside any
  statement, so the check is made when it is attached: `ATTACH` of anything
  but an in-memory database, a `postgres:` connection or a remote URL needs
  both file roles unless the file is in a data directory. The catalog file of a
  `ducklake_fdw` server with `frozen_url` is attached for whichever role
  queries it first, because the role that defined the server was checked. An
  attached database is [shared by all backends](#state-shared-by-all-backends):
  every `ducklake_superuser` member can read and write it.
- **Extensions.** `INSTALL` and `LOAD` in `ducklake.raw_query()` need both
  file roles. Extensions DuckDB loads on its own (`httpfs` for a remote path)
  need none. An extension that reads files with its own code instead of
  DuckDB's file system (for example `sqlite_scan()`) is not covered by the
  check; only `ducklake_superuser` members can call such functions.
- **The engine's own directories**: its temporary directory
  ([`ducklake.worker_temp_directory`](settings.md#ducklakeworker_temp_directory),
  by default below `base/pgsql_tmp`),
  extension directory and directory of persistent secrets. Statements of roles
  without file roles cannot name files there.
- **DuckDB logging.** The log is engine-wide and is written by whichever
  statement flushes it, so `enable_logging()` refuses file storage
  (`storage => 'file'`, `storage_path`, `storage_config`) for every role;
  logging to memory works as before.
- **The maintenance worker** runs as the bootstrap superuser and so with both
  file roles. Together with the first gap above this leaves one way around the
  check: a role that changes the paths in the metadata tables can make the
  maintenance worker, or a role with file roles that uses the table, write
  DuckLake data files to, read Parquet files from, or (with
  `ducklake.maintenance_cleanup_old_files`) remove a file at a local path of
  its choosing.

DuckDB's own `enable_external_access`, `allowed_directories` and
`allowed_paths` are not what enforces this and are not needed for it. Set
through [`ducklake.worker_duckdb_settings`](settings.md#ducklakeworker_duckdb_settings)
they restrict the engine further, for all roles including superusers, and
remote paths as well; they cannot widen what a role may do.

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
  member of `ducklake_superuser` can use and detach it, also when it is a
  server file that only the attaching role was allowed to open. The catalogs behind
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
the `SELECT`/`UPDATE`/`DELETE` gaps; `test/regression/sql/file_access.sql`
verifies the server file rules for each predefined role.

## References

- [DuckLake Access Control guide](https://ducklake.select/docs/stable/duckdb/guides/access_control) -- DuckLake's native ACL model
- `src/planner/planner.cpp` -- `check_view_perms_recursive()` and `pgducklake::PlanNode()`
- `src/worker/file_access.cpp` -- the worker's file system and the path checks
