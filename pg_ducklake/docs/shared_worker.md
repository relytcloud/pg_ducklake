# Shared DuckDB Worker

By default every PostgreSQL backend embeds its own DuckDB instance, so each
connection pays for its own DuckDB startup, threads, memory and caches. With
`ducklake.use_shared_worker = on`, eligible queries and writes are instead
dispatched to one background worker per database (`pg_ducklake duckdb worker`
in `pg_stat_activity`) that hosts a single DuckDB engine shared by all
backends. The worker starts on the first dispatch and keeps running. Dispatch
needs `pg_ducklake` in `shared_preload_libraries` (it registers shared memory
at startup).

A dispatched statement is planned, explained and run by the worker, so a
backend whose statements are all dispatched never creates a DuckDB instance of
its own.
The first statement that is not eligible (see below) creates one, and the
backend keeps it until it exits.

The worker never reads PostgreSQL tables itself. The DuckLake metadata SQL a
query needs is sent back to the dispatching backend, which runs it inside its
own transaction and snapshot exactly as it would in-process, so permissions and
visibility are unchanged.

Rows the worker needs from PostgreSQL (the inlined rows of a DuckLake table,
the metadata tables `ducklake.freeze()` copies, PostgreSQL tables a dispatched
query reads) are streamed the same way: the backend opens a cursor for the
scan and the worker fetches it batch by batch as DuckDB asks for rows, at most
`ducklake.worker_scan_batch_size` at a time, so neither side holds more than
one batch of a scan. The cursor keeps the snapshot it was opened with and is
closed when the scan is exhausted or its query ends in the worker; a scan cut
short by a `LIMIT` stops fetching. The cursor of a query the backend abandoned
(a closed cursor, a cancel) goes with the next dispatched statement or the end
of the (sub)transaction, whichever comes first.

```sql
SET ducklake.use_shared_worker = on;
SELECT count(*) FROM my_ducklake_table;   -- planned and run in the worker
DELETE FROM my_ducklake_table WHERE id < 10;   -- so is this
```

## What is dispatched

A statement runs in the worker only when all of the following hold:

- it is a `SELECT`, `INSERT`, `UPDATE`, `DELETE` or `MERGE` (no DDL, `COPY`,
  or data-modifying CTE);
- it references no PostgreSQL relation: heap tables, temporary tables, views
  over them and DuckLake foreign tables keep the whole query in-process;
- it calls no ducklake-only function (`ducklake.query()`, snapshot or
  maintenance functions, ...);
- the backend's own DuckDB instance has no open transaction, that is, the
  transaction has not already written to a DuckLake table in-process.

`EXPLAIN` and `EXPLAIN ANALYZE` of such a statement show the worker's plan.

Inserts that the backend writes natively, without any DuckDB (see
`ducklake.enable_direct_insert`), are unaffected.

Everything else runs in-process, exactly as with
`ducklake.use_shared_worker = off`.

### Transaction blocks

Until a transaction block writes, its statements are dispatched one by one.
Each reads the DuckLake snapshot visible to the backend's PostgreSQL snapshot,
so it follows the isolation level: under `READ COMMITTED` every statement sees
the latest commit, under `REPEATABLE READ` the whole transaction keeps its
first snapshot. In-process, a transaction block pins the DuckLake snapshot of
its first DuckDB statement at every isolation level.

The first dispatched write opens a DuckDB transaction in the worker that
belongs to this PostgreSQL transaction. Every later statement of the block
runs in it, so the block reads its own writes and, as in-process, keeps the
DuckLake snapshot of that first write. `COMMIT` commits it: the worker writes
the data files and the backend writes the DuckLake metadata inside its own
transaction. A rollback, an error or a lost connection rolls it back in the
worker. As in-process, `SAVEPOINT` is not available while it is open.

The two engines cannot share a transaction. Once a block has written in the
worker, a statement that needs the backend's DuckDB (DDL on a DuckLake table,
a join with a PostgreSQL table, a ducklake-only function) fails; a block that
needs both must run with `ducklake.use_shared_worker = off`, or use the
backend's DuckDB before its first DuckLake write, which keeps the whole block
in-process. A write outside a transaction block commits with its statement.

### One catalog per backend

The worker attaches the DuckLake once for every backend that dispatches to it,
and a backend's queries only use its own attach. DuckLake caches schemas, table
statistics and file lists per attach, so the backends share the engine, its
threads and its memory, but never a cached view of the catalog. A backend's
first dispatch pays for the attach, the worker drops it once the backend has
exited, and replaces it after the backend rolled back a transaction that had
written, or used its own DuckDB instance (which may have changed catalog
options). Secrets are still shared by the whole engine.

## Settings

| GUC | Purpose |
| :-- | :------ |
| [`ducklake.use_shared_worker`](settings.md#ducklakeuse_shared_worker) | Enable dispatch for this session |
| [`ducklake.max_worker_sessions`](settings.md#ducklakemax_worker_sessions) | Concurrent dispatched queries; further dispatches wait |
| [`ducklake.worker_threads`](settings.md#ducklakeworker_threads) | DuckDB threads of the worker's engine |
| [`ducklake.worker_memory_limit`](settings.md#ducklakeworker_memory_limit) | Memory limit of the worker's engine |
| [`ducklake.worker_temp_directory`](settings.md#ducklakeworker_temp_directory) | Spill directory for the worker's engine |
| [`ducklake.worker_duckdb_settings`](settings.md#ducklakeworker_duckdb_settings) | Engine-wide DuckDB settings, per database |
| [`ducklake.worker_page_size`](settings.md#ducklakeworker_page_size) | Size of one result page |
| [`ducklake.worker_arena_pages`](settings.md#ducklakeworker_arena_pages) | Result pages shared by all dispatched queries |
| [`ducklake.worker_reserved_pages`](settings.md#ducklakeworker_reserved_pages) | Pages reserved for each dispatched query |
| [`ducklake.worker_scan_batch_size`](settings.md#ducklakeworker_scan_batch_size) | Size of one batch of rows a backend reads for the worker |

The engine settings are read when the worker starts; after changing them,
terminate the worker (`pg_terminate_backend()` on its pid) and the next
dispatch starts a fresh one.

Results travel through a page arena in shared memory: the worker writes each
result chunk into a page once and the backend reads it in place. The arena
is shared by every dispatched query of the database, so `worker_arena_pages`
times `worker_page_size` bounds the memory results in flight can take, and a
query whose backend consumes slowly waits for pages instead of buffering.
Each query is admitted only once `worker_reserved_pages` pages are free for
it and always makes progress on them, so a stalled client never blocks the
others; the pages beyond `max_worker_sessions` times `worker_reserved_pages`
are a shared overflow. Nested result types and
rows larger than a page are sent through the message queue instead.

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

## Observing dispatch

`ducklake.worker_stats()` (superuser role only) reports the worker's pid, the
number of sessions it is serving right now, the number it has served since it
started, and whether the calling backend has created a DuckDB instance of its
own. Planning a query and running it are separate sessions. The first three
columns are NULL while no worker is registered for the database:

```sql
SELECT * FROM ducklake.worker_stats();
 worker_pid | active_sessions | total_sessions | backend_has_engine
------------+-----------------+----------------+--------------------
      48213 |               1 |             37 | f
```

A query that did not change `total_sessions` ran in-process.

## Limitations

- DDL, `COPY`, ducklake-only functions and statements that also read
  PostgreSQL tables are not dispatched (see above); a backend that runs one
  creates its own DuckDB instance, and a transaction block cannot run one after
  it wrote in the worker.
- A backend cannot change engine-wide DuckDB settings (see
  [DuckDB settings](#duckdb-settings)).
  `ducklake.last_committed_snapshot()` does not report commits made in the
  worker.
- Planning costs one extra round trip to the worker per plan.
- Inlined rows of a table are shipped from the backend to the worker, batch
  by batch, for each query that reads them.
- A scan that the backend runs for the worker is not parallel, and a query
  cancel is noticed between two of its batches.
- The worker's S3/Azure secrets come from the user mappings visible to the
  bootstrap superuser, i.e. `PUBLIC` mappings on the `ducklake_secret` servers.
  Per-user mappings are not honored for dispatched queries.
- The worker keeps a connection to its database, so `DROP DATABASE` needs
  `WITH (FORCE)` or terminating the worker first.
