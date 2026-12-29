# Shared DuckDB Worker

pg_ducklake does not run DuckDB in the PostgreSQL backends. One background
worker per database (`pg_ducklake duckdb worker` in `pg_stat_activity`) hosts a
single DuckDB engine, and every statement that needs DuckDB is sent to it:
queries and writes on DuckLake tables, DDL on them, the `ducklake.*` functions
and procedures, and the work of the maintenance worker. The backends of a
database share the engine's threads, memory and caches, and none of them pays
for a DuckDB startup. The worker starts with the first statement that needs it
and keeps running.

```sql
SELECT count(*) FROM my_ducklake_table;        -- planned and run in the worker
DELETE FROM my_ducklake_table WHERE id < 10;   -- so is this
```

## Requirements

- `pg_ducklake` must be in `shared_preload_libraries`: the worker and the
  backends share memory that is reserved at server start. When the library is
  loaded any other way, `CREATE EXTENSION pg_ducklake` and every use of the
  extension fail with `pg_ducklake needs to be loaded via
  shared_preload_libraries`.
- Each database that uses DuckLake takes one slot of `max_worker_processes`
  for its worker for as long as the server runs, next to the maintenance
  launcher and its short-lived workers.

## How a statement runs

A statement is planned, explained and run by the worker. The worker never
reads PostgreSQL tables itself. The DuckLake metadata SQL a statement needs is
sent back to the backend that issued it, which runs it inside its own
transaction and snapshot, so permissions and visibility are those of the
backend.

Rows the worker needs from PostgreSQL (the inlined rows of a DuckLake table,
the metadata tables `ducklake.freeze()` copies, PostgreSQL tables a query
joins with DuckLake tables) are streamed the same way: the backend opens a
cursor for the scan and the worker fetches it page by page as DuckDB asks
for rows, so neither side holds more than one page of a scan (see
[Control plane and data plane](#control-plane-and-data-plane)). The cursor keeps the snapshot it was
opened with and is closed when the scan is exhausted or its query ends in the
worker; a scan cut short by a `LIMIT` stops fetching. The cursor of a query
the backend abandoned (a closed cursor, a cancel) goes with the next statement
sent to the worker or the end of the (sub)transaction, whichever comes first.

`EXPLAIN` and `EXPLAIN ANALYZE` show the worker's plan.

Inserts that the backend writes natively (see `ducklake.enable_direct_insert`)
need no DuckDB and stay in the backend.

### Statements the worker cannot run

These fail with an error instead of running some other way:

- a query on DuckLake tables with a data-modifying statement in `WITH`;
- a query on DuckLake tables issued while the backend is in parallel mode,
  for example from a function that a parallel query calls;
- any statement that needs DuckDB during recovery: the worker starts once
  recovery has ended, so a hot standby cannot read DuckLake tables;
- a write to DuckLake tables inside a subtransaction (after `SAVEPOINT`, in a
  PL/pgSQL `EXCEPTION` block). Reads work there;
- `SAVEPOINT`, `ROLLBACK TO`, and anything else that opens a subtransaction,
  once the worker holds a transaction for the block (see
  [Transaction blocks](#transaction-blocks)): the worker's transaction cannot
  roll back to a savepoint.

### Transaction blocks

Until a transaction block writes, its statements are sent to the worker one
by one. Each reads the DuckLake snapshot visible to the backend's PostgreSQL
snapshot, so it follows the isolation level: under `READ COMMITTED` every
statement sees the latest commit, under `REPEATABLE READ` the whole
transaction keeps its first snapshot.

The first statement that writes (DML or DDL on a DuckLake table), or that
calls a `ducklake.*` function or procedure DuckDB runs (`ducklake.snapshots()`,
`ducklake.flush_inlined_data()`, `ducklake.raw_query()`, ...), opens a DuckDB
transaction in the worker that belongs to this PostgreSQL transaction. Every
later statement of the block runs in it, so the block reads its own writes and
keeps the DuckLake snapshot of that first statement. A `READ COMMITTED` block
therefore stops seeing new commits from that statement on, not from its first
read. `COMMIT` commits it: the worker writes the data files
and the backend writes the DuckLake metadata inside its own transaction. A
rollback, an error or a lost connection rolls it back in the worker. A write
outside a transaction block commits with its statement.

### One catalog per backend

The worker attaches the DuckLake once for every backend that uses it, and a
backend's statements only use its own attach. DuckLake caches schemas, table
statistics and file lists per attach, so the backends share the engine, its
threads and its memory, but never a cached view of the catalog. A backend's
first statement pays for the attach, the worker drops it once the backend has
exited, and replaces it after the backend rolled back a transaction that had
written. `ducklake.recycle_ddb()` makes the worker replace the calling
backend's connection and attach at once: session settings, variables and
temporary objects of the backend are gone, other backends are not affected.

`ducklake.last_committed_snapshot()` belongs to the attach as well: it returns
the snapshot of the last commit the worker made for the calling backend, and
NULL before the first one and after `ducklake.recycle_ddb()`. Commits of other
backends, rolled-back transactions and inserts the backend wrote natively do
not change it.

Secrets, databases a user attached with `ducklake.raw_query('ATTACH ...')` and
the catalogs of `ducklake_fdw` servers are not per backend: the whole engine
shares them (see [access_control.md](access_control.md#state-shared-by-all-backends)).

## Server files

The engine runs as the server's operating system user for every role, so the
worker replaces its local file system with one that asks, for each file a
statement touches, whether the role that dispatched the statement may: every
dispatched query carries whether that role has the privileges of
`pg_read_server_files` and `pg_write_server_files`, and outside the DuckLake
data directories (`pg_ducklake` under the data directory and
[`ducklake.allowed_directories`](settings.md#ducklakeallowed_directories))
those decide. File access the engine makes outside any statement is limited to
those directories, its own temporary, extension and secret directories, and
database files whose `ATTACH` was authorized. `ATTACH` of a local database
file, `INSTALL` and `LOAD` need both file roles, and `enable_logging()` cannot
log to a file. [access_control.md](access_control.md#server-files) has the
rule in full.

## Settings

| GUC | Purpose |
| :-- | :------ |
| [`ducklake.max_worker_sessions`](settings.md#ducklakemax_worker_sessions) | Concurrent statements in the worker; further ones wait |
| [`ducklake.worker_arena_pages`](settings.md#ducklakeworker_arena_pages) | Pages shared by all statements in the worker |
| [`ducklake.worker_duckdb_settings`](settings.md#ducklakeworker_duckdb_settings) | Engine-wide DuckDB settings, per database |
| [`ducklake.worker_memory_limit`](settings.md#ducklakeworker_memory_limit) | Memory limit of the worker's engine |
| [`ducklake.worker_page_size`](settings.md#ducklakeworker_page_size) | Size of one page |
| [`ducklake.worker_reserved_pages`](settings.md#ducklakeworker_reserved_pages) | Pages reserved for each statement in the worker |
| [`ducklake.worker_temp_directory`](settings.md#ducklakeworker_temp_directory) | Spill directory for the worker's engine |
| [`ducklake.worker_threads`](settings.md#ducklakeworker_threads) | DuckDB threads of the worker's engine |

The engine settings are read when the worker starts; after changing them,
terminate the worker (`pg_terminate_backend()` on its pid) and the next
statement starts a fresh one.

## Control plane and data plane

A backend and the worker share two things, and each has one job.

```text
          +--------------------------------------- PostgreSQL server ----------------------------------------+
          |                                                                                                  |
          |                            +...............................+                                     |
          |    find worker, post DSM   : +---------------------------+ :                                     |
          |            +---------------->| worker registry + mailbox | :                                     |
          |            |               : +---------------------------+ :                                     |
          |            |               :                               :   +------------------------------+  |
          |    +------------------+    :                               :   | DuckDB                       |  |
          |  +------------------+ |    :    +-----------------------+  :   |   +-----------+              |  |
          |  | Backends         | |    :  +-----------------------+ :  :   | +-----------+ | +----------+ |  |
          |  |                  | |-------->(  request ring   )------------->|           | | |          | |  |
          |  |+----------------+| |    :  :                       : :  :   | |           | | |          | |  |
          |  || heap           || |<--------(  response ring  )<-------------|           | | |          | |  |
SQL -------->|+----------------+| |    :  : dsm segments: control :-+  :   | |connections| | | DuckLake | |  |
          |  |+----------------+| |    :  +-----------------------+    :   | |           | | | extension| |  |
          |  || catalog +      || |    :                               :   | |           | | |          | |  |
          |  || inlined tables || |    :  +-------------------------+  :   | |           | | |          | |  |
          |  |+----------------+|-+<----->|[#][#][ ][ ][#][ ][ ][ ] |<------>|           |-+ |          | |  |
          |  +------------------+      :  | page arena: data plane  |  :   | +-----------+   +----------+ |  |
          |                            :  +-------------------------+  :   +------------------------------+  |
          |                            +........ shared memory ........+                           ^         |
          +----------------------------------------------------------------------------------------|---------+
                                                                                                   |
                                                                                                   v
                                                                        Parquet files: S3, Azure, GCS or local
```

**The rings are the control plane.** Every dispatched statement has its own
shared memory segment with a request ring (backend to worker) and a response
ring (worker to backend). They carry the query text and its parameters, the
result schema, the end of the result or its error, the worker's requests to
the backend and the backend's replies, and page numbers. A request is the SQL
the backend is to run; a reply says what happened: a cursor id, a column
list, a yes or no, an error. No row ever travels on a ring. The rings are
small (16kB each), since a segment is created for every dispatch; a frame
larger than its ring, such as a very long query text, is passed through it
piece by piece.

**The page arena is the data plane.** One arena per worker, shared by every
statement of the database, carries all rows, in both directions:

- *Results.* The worker writes result rows into a page and sends its number;
  the backend reads the rows in place and sends the number back when it is
  done with them.
- *Rows from the backend.* When the worker needs rows from PostgreSQL (a heap
  table scan, the result of DuckLake metadata SQL, inlined rows, the metadata
  tables `ducklake.freeze()` copies), it takes a page and lends it to the
  backend with the request. The backend writes the rows into the page while it
  answers, and the worker reads them in place. One request fills one page; the
  worker asks again for the next.

A page holds rows laid out for reading in place: fixed-width columns as
arrays, text and bytea as offsets and bytes, each with a null mask. What does
not fit that layout is serialized and copied through pages instead: rows with
nested types (arrays, structs, maps), and a single row larger than a page,
which takes as many pages as it needs, one after the other. A value larger
than the whole arena therefore still passes.

Only the worker takes pages from the arena. A backend never waits for a page:
it writes into the one it was lent and reads the ones it was sent, so a
backend stays as interruptible as any PostgreSQL query. When a statement
fails, is cancelled, or its backend exits, the worker takes back every page
the statement had, including one its backend was writing. When the worker
exits, its arena goes with it and the statements it was running fail.

`worker_arena_pages` times `worker_page_size` bounds the memory rows in
flight can take, and a query whose backend consumes slowly waits for pages
instead of buffering. Each query is admitted only once `worker_reserved_pages`
pages are free for it and always makes progress on them, in both directions
at once, so a stalled client never blocks the others; the pages beyond
`max_worker_sessions` times `worker_reserved_pages` are a shared overflow.
Rows the backend wrote stay in their page while DuckDB uses them only if the
page came from the overflow; rows in a reserved page are copied out and the
page is free again at once, so a query never waits for a page that its own
rows hold.

## DuckDB settings

DuckDB statements a user writes with `ducklake.raw_query()` run on a worker
connection that is kept for the backend, and the rule for settings is:
settings that are local to a session are set by the backend, engine-wide
settings are set for the database.

- **Session settings and variables.** `SET`, `RESET` and `SET VARIABLE` apply
  to the calling backend only and last until it disconnects or calls
  `ducklake.recycle_ddb()`. The scope is always the session, also for
  `SET GLOBAL` and for settings whose default scope in DuckDB is global
  (`default_order`, `preserve_insertion_order`, the `ducklake_*` settings,
  ...). `TimeZone` and `ducklake_default_table_path` follow the backend's
  PostgreSQL settings with every statement.
- **Engine-wide settings.** A setting DuckDB can only set globally (`threads`,
  `memory_limit`, `disabled_optimizers`, `lock_configuration`, ...), or whose
  session value the engine would ignore or apply to the whole process
  (`allocator_background_threads`, `wal_autocheckpoint_entries`, ...), is
  refused from a backend, as are the checkpoint pragmas. A superuser sets
  these per database:

  ```sql
  ALTER DATABASE mydb SET ducklake.worker_duckdb_settings = $$threads = 8; memory_limit = '16GB'$$;
  SELECT pg_terminate_backend(worker_pid) FROM ducklake.worker_stats();
  ```

  The worker applies the list when it starts and does not start if DuckDB
  refuses an entry; see
  [`ducklake.worker_duckdb_settings`](settings.md#ducklakeworker_duckdb_settings)
  for the format, validation and `lock_configuration`.

## Observing the worker

`ducklake.worker_stats()` (superuser role only) reports the worker's pid, the
number of sessions it is serving right now and the number it has served since
it started, then the number of pages in its arena and how many of them are
free. Planning a query and running it are separate sessions. Every page is
free again once no statement is running. The columns are NULL while no worker
is registered for the database:

```sql
SELECT * FROM ducklake.worker_stats();
 worker_pid | active_sessions | total_sessions | arena_pages | free_arena_pages
------------+-----------------+----------------+-------------+------------------
      48213 |               1 |             37 |          64 |               62
```

## Limitations

- Some statements cannot run at all (see
  [Statements the worker cannot run](#statements-the-worker-cannot-run)).
- A backend cannot change engine-wide DuckDB settings (see
  [DuckDB settings](#duckdb-settings)).
- Planning costs one extra round trip to the worker per plan.
- Inlined rows of a table are shipped from the backend to the worker, page
  by page, for each query that reads them.
- A scan that the backend runs for the worker is not parallel, takes one
  round trip per page, and a query cancel is noticed between two of its pages.
- The worker's S3/Azure secrets come from the user mappings of the bootstrap
  superuser and from `PUBLIC` mappings on the `ducklake_secret` servers.
  Mappings of other roles are not honored.
- Opening a subtransaction from PL/pgSQL (an `EXCEPTION` block) after the
  block wrote DuckLake tables ends the session with a `FATAL` error instead
  of failing the statement.
- The worker keeps a connection to its database, so `DROP DATABASE` needs
  `WITH (FORCE)` or terminating the worker first.
