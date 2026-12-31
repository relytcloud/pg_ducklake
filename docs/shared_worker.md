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
cursor for the scan and the worker fetches it a few pages at a time as DuckDB
asks for rows, so neither side holds more than a few pages of a scan (see
[Control plane and data plane](#control-plane-and-data-plane)). The cursor keeps the snapshot it was
opened with and is closed when the scan is exhausted or its query ends in the
worker; a scan cut short by a `LIMIT` stops fetching. The cursor of a query
the backend abandoned (a closed cursor, a cancel) goes with the next statement
sent to the worker or the end of the (sub)transaction, whichever comes first.

`EXPLAIN` and `EXPLAIN ANALYZE` show the worker's plan.

### Statements the worker cannot run

These fail with an error instead of running some other way:

- a query on DuckLake tables with a data-modifying statement in `WITH`;
- a query on DuckLake tables issued while the backend is in parallel mode,
  for example from a function that a parallel query calls;
- any statement that needs DuckDB during recovery: the worker starts once
  recovery has ended, so a hot standby cannot read DuckLake tables;
- `COPY <table> FROM` into a DuckLake table, whatever the source (`STDIN`, a
  file, `PROGRAM`). `COPY` into a temporary table and then run
  `INSERT INTO <table> SELECT ... FROM <temporary table>`; a table created
  `WITH (ducklake.volatile_buffer = true)` accepts `COPY FROM` directly;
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
backends and rolled-back transactions do not change it.

Secrets, databases a user attached with `ducklake.raw_query('ATTACH ...')` and
the catalogs of `ducklake_fdw` servers are not per backend: the whole engine
shares them (see [access_control.md](access_control.md#state-shared-by-all-backends)).

## Server files

The engine runs as the server's operating system user for every role, so the
worker replaces its local file system with one that asks, for each file a
statement touches, whether the role that dispatched the statement may: every
dispatched query carries whether that role has the privileges of
`pg_read_server_files` and `pg_write_server_files`, and outside the DuckLake
data directories (the database's own `pg_ducklake/<database oid>` under the
data directory and
[`ducklake.allowed_directories`](settings.md#ducklakeallowed_directories))
those decide. The worker serves one database, so the directories of the other
databases are outside. File access the engine makes outside any statement is limited to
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
| [`ducklake.worker_oom_score_adj`](settings.md#ducklakeworker_oom_score_adj) | Linux OOM score adjustment of the worker |
| [`ducklake.worker_page_size`](settings.md#ducklakeworker_page_size) | Size of one page |
| [`ducklake.worker_reserved_pages`](settings.md#ducklakeworker_reserved_pages) | Pages reserved for each statement in the worker |
| [`ducklake.worker_temp_directory`](settings.md#ducklakeworker_temp_directory) | Spill directory for the worker's engine |
| [`ducklake.worker_threads`](settings.md#ducklakeworker_threads) | DuckDB threads of the worker's engine |

The engine settings are read when the worker starts; after changing them,
terminate the worker (`pg_terminate_backend()` on its pid) and the next
statement starts a fresh one.

## Control plane and data plane

A backend and the worker share two things, and each has one job.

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
  tables `ducklake.freeze()` copies), it takes pages and lends them to the
  backend with the request. The backend writes the rows into the pages while
  it answers, and the worker reads them in place. A request lends one page
  when a scan opens and twice as many each time the scan comes back, up to 8,
  so a scan a `LIMIT` ends early reads little; the backend says how many
  pages it wrote and the others are free again at once.

A page holds rows laid out for reading in place: fixed-width columns as
arrays, text and bytea as offsets and bytes, each with a null mask. What does
not fit that layout is serialized and copied through pages instead: rows with
nested types (arrays, structs, maps), and a single row larger than a page,
which takes as many pages as it needs, one after the other. A value larger
than the whole arena therefore still passes.

Only the worker takes pages from the arena. A backend never waits for a page:
it writes into the ones it was lent and reads the ones it was sent, so a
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
A request waits only for its first page, and only while the query has no
free reserved page and the overflow is empty. The pages beyond the first come
from the free overflow alone, as many as are free at that moment, never from
a reserve, and never more than the query's share of the overflow: the
overflow divided by `max_worker_sessions`, at least one page. Rows the
backend wrote stay in their page while DuckDB uses them only if the page came
from the overflow within that share; rows in any other page are copied out
and the page is free again at once, so a query never waits for a page that
its own rows hold and its scans never pin more than its share. With an
overflow smaller than two pages per session every request lends one page.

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
free, then the number of requests that lent pages to a backend since it
started and the number of pages they lent. Planning a query and running it
are separate sessions. Every page is free again once no statement is running. The columns are NULL while no worker
is registered for the database:

```sql
SELECT * FROM ducklake.worker_stats();
 worker_pid | active_sessions | total_sessions | arena_pages | free_arena_pages | page_requests | lent_pages
------------+-----------------+----------------+-------------+------------------+---------------+------------
      48213 |               1 |             37 |          64 |               62 |           412 |       1873
```

## Failures

How a process ends decides what its loss means. An exit that PostgreSQL treats
as clean (an error, `pg_terminate_backend()`, `SIGTERM`, a client that
disconnects, a shutdown) concerns that process only. A process killed by a
signal (`SIGKILL` from the kernel's out-of-memory killer, a segmentation
fault, an abort) makes PostgreSQL terminate every session of every database
and reinitialize, as for any process attached to shared memory, whether it
was a backend or the worker. `test/e2e/test_worker_failures.py` pins what
follows.

**A backend exits cleanly.** The worker keeps running and other backends
notice nothing: their statements, cursors and transactions go on. The worker
interrupts the backend's statements, rolls back its transaction, deletes the
data files that transaction wrote, takes back its sessions and pages, and
drops its connection and its DuckLake attach. A backend that waits for a lock
does not notice that its client left; a `COMMIT` it was running still
completes.

**The worker exits cleanly.** This is what `pg_terminate_backend()` on its
pid does, and an internal error of DuckDB that invalidates the engine (the
statement that hit it gets the error first). The server and every session
stay, and the workers of other databases are not affected. The worker ignores
`pg_cancel_backend()` on its pid: a statement is cancelled through the backend
that issued it.

- Statements the worker was running fail with `duckdb worker exited while
  the query was running`, statements that waited for a free session with
  `duckdb worker exited before accepting the query`. A backend that is busy
  with its own part of a statement (a scan for the worker, the metadata of a
  commit) fails when it turns to the worker again.
- A transaction block that wrote has lost its transaction in the worker. The
  worker rolled it back and deleted its data files on the way out. The next
  statement that needs DuckDB, `COMMIT` included, fails with `the duckdb
  worker no longer holds this transaction`, and the block can only be rolled
  back, with everything else it did in PostgreSQL.
- A block that only read goes on with the new worker. An open cursor returns
  the rows of the pages its backend already holds and fails at the next one.
- What backends created in the engine with `ducklake.raw_query()` is gone:
  settings, variables, temporary tables, secrets.
- Nothing restarts the worker but the next statement that needs it, which
  takes some tens of milliseconds longer.

[Error codes](#error-codes) lists the SQLSTATE of each of these errors.

**The worker cannot start.** Each statement that needs it makes one attempt
and fails with the reason (`duckdb worker failed to start: ...`); nothing
retries in the background, and statements that need no DuckDB work. A
backend that waits for a starting worker can be cancelled, and the worker
finishes starting without it.

**A process is killed by a signal.** Every session loses its connection
(`57P02`, or a closed socket), PostgreSQL recovers and accepts sessions
again, and the first statement that needs DuckDB starts a new worker. With
`restart_after_crash = off` the server stays down instead. No transaction is
left half applied: a DuckLake commit is the commit of the backend's
PostgreSQL transaction, which holds all its metadata. A `COMMIT` that was
running is either absent as a whole or, once its commit record was written,
complete, as for any PostgreSQL transaction. What is lost are the data files
of transactions that had not committed: nobody was left to delete them. No
metadata refers to them, and they stay on disk until
`ducklake.cleanup_orphaned_files()` is called; background maintenance does
not remove them. That function deletes every file below the data path that
the calling database does not know. Each database has its own data path by
default, and the function refuses to run where another database may store
files below the same one (see [`data_path`](settings.md#data_path)).

**Shutdown.** In a fast shutdown the worker rolls back the open transactions
and deletes their files, and so does a worker that finds its postmaster
gone, before it exits by itself. An immediate shutdown leaves the files
behind as a crash does. No shutdown waits for the worker's statements.

**Memory.** A query that reaches the worker's memory limit spills to the
worker's temporary directory; one that cannot spill, or exceeds the limit of
that directory, fails with DuckDB's `Out of Memory Error`. The worker and the
other statements go on and the memory is free again. If the operating system
kills the worker for its memory instead, that is the crash restart described
above for every database of the server. The defaults are chosen to make the
first outcome the likely one, and the deployment decides the rest:

- *The limit.* By default each worker limits its engine to a share of the
  memory that `shared_buffers` leaves, counting a container's cgroup limit
  (see [`ducklake.worker_memory_limit`](settings.md#ducklakeworker_memory_limit)),
  and logs it when it starts:
  `pg_ducklake duckdb worker: memory limit 7.9 GiB, temporary directory "..." (limit ...), 8 threads, oom_score_adj 0`.
  There is one worker per database with DuckLake tables in use, and their
  limits add up.
- *Memory outside the limit.* DuckDB's limit is not a limit of the process:
  allocator caches of the threads, Parquet and network buffers and the
  backends' own memory (`work_mem`, result sets) come on top. Size the
  machine or the container so that `shared_buffers`, the workers' limits and
  that headroom fit; fewer threads
  ([`ducklake.worker_threads`](settings.md#ducklakeworker_threads)) mean less
  memory outside the limit.
- *Spill space.* The default temporary directory is below
  `base/pgsql_tmp` in the data directory, limited by `temp_file_limit` or
  else to 90% of the free space (see
  [`ducklake.worker_temp_directory`](settings.md#ducklakeworker_temp_directory)).
  Set one of the two limits, or use another volume, where a full data volume
  would stop the server.
- *The OOM killer (Linux).* Whichever PostgreSQL process the kernel kills,
  the server restarts all of them, so what matters is that the kernel does
  not kill the postmaster and that it has no reason to kill anything. Follow
  PostgreSQL's advice: avoid memory overcommit (`vm.overcommit_memory = 2`)
  where the machine is dedicated to the server, and start the postmaster
  with `oom_score_adj = -1000` (or `-900`) and
  `PG_OOM_ADJUST_FILE=/proc/self/oom_score_adj` in its environment, which
  resets the score of every child process, the worker included, to
  `PG_OOM_ADJUST_VALUE` (default `0`). The worker is usually the largest
  process and therefore the kernel's first choice.
  [`ducklake.worker_oom_score_adj`](settings.md#ducklakeworker_oom_score_adj)
  changes the worker's score alone; lowering it only moves the kill to a
  backend, with the same restart, so the limit is the protection and the
  score is not.
- *Containers.* Give the container a memory limit; the automatic limit
  follows it. Under Kubernetes set the memory request equal to the limit
  (Guaranteed QoS), which lowers the score of all processes of the pod.
  [docker/README.md](../docker/README.md#memory) has the `docker run`
  options.

**A worker that makes no progress.** A backend never waits for the worker
uninterruptibly: `statement_timeout`, a cancel and `pg_terminate_backend()`
end every wait.

## Error codes

An error keeps the SQLSTATE PostgreSQL raised it with. Errors of the worker
and of DuckDB have these, chosen by what a client should do; `XX000` is left
for internal errors.

| Condition | SQLSTATE | What to do |
| :-- | :-- | :-- |
| The worker exited while the statement ran or waited for it | `57P01` | Retry the statement; in a transaction block that wrote DuckLake tables, the transaction |
| The worker did not start in time, or exited while starting | `57P03` | Retry the statement |
| `the duckdb worker no longer holds this transaction` | `40001` | Roll back and retry the transaction |
| A DuckLake commit conflict, and any other DuckDB `TransactionContext Error` | `40001` | Roll back and retry the transaction |
| Query cancel, `statement_timeout`, also during `COMMIT` | `57014` | |
| DuckDB `Out of Memory Error`: over the memory limit, or over the limit of the spill directory | `53200` | Retry later, or raise the limit |
| No free background worker slot (`max_worker_processes`), more than 16 databases with a worker | `53400` | Raise the limit |
| The worker cannot start because DuckDB refuses an entry of `ducklake.worker_duckdb_settings` | `F0000` | Correct the setting |
| The library is not in `shared_preload_libraries` | `55000` | |
| A file outside the DuckLake data directories without the file roles | `42501` | |
| A statement the worker cannot run (see [above](#statements-the-worker-cannot-run)), an engine-wide `SET` from a backend, DuckDB `Not implemented Error` | `0A000` | |
| DuckDB `Parser Error` | `42601` | |
| DuckDB `Catalog Error`: a missing or existing table or view, schema, function, other object | `42P01`, `3F000`, `42883`, `42704`; `42P07`, `42P06`, `42723`, `42710` | |
| DuckDB `Binder Error`: unknown column, no matching function, any other | `42703`, `42883`, `42000` | |
| Any other DuckDB `Catalog Error` | `42000` | |
| DuckDB `Conversion Error`, `Out of Range Error`, division by zero, `Invalid Input Error` | `22000`, `22003`, `22012`, `22023` | |
| DuckDB `Constraint Error`, `Dependency Error` | `23000`, `2BP01` | |
| DuckDB `Mismatch Type Error`, `Invalid type Error`, a parameter whose type cannot be resolved | `42804`, `42804`, `42P18` | |
| DuckDB `IO Error`, `HTTP Error` | `58030` | |
| DuckDB `INTERNAL Error`, `FATAL Error`, a violated protocol between backend and worker, every other DuckDB error | `XX000` | Report it |

The code follows the type of the DuckDB error, never its text. DuckDB does not
tell a `NOT NULL` violation from a unique one, nor an invalid text
representation from an overflow in a cast, so those share the code of their
class.

## Limitations

- Some statements cannot run at all (see
  [Statements the worker cannot run](#statements-the-worker-cannot-run)).
- A backend cannot change engine-wide DuckDB settings (see
  [DuckDB settings](#duckdb-settings)).
- Planning costs one extra round trip to the worker per plan.
- Inlined rows of a table are shipped from the backend to the worker, page
  by page, for each query that reads them.
- A scan that the backend runs for the worker is not parallel, takes one
  round trip per 1 to 8 pages, and a query cancel is noticed between two of
  its pages.
- The worker's S3/Azure secrets come from the user mappings of the bootstrap
  superuser and from `PUBLIC` mappings on the `ducklake_secret` servers.
  Mappings of other roles are not honored.
- Opening a subtransaction from PL/pgSQL (an `EXCEPTION` block) after the
  block wrote DuckLake tables ends the session with a `FATAL` error instead
  of failing the statement.
- The worker keeps a connection to its database, so `DROP DATABASE` needs
  `WITH (FORCE)` or terminating the worker first.
