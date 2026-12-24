# Shared DuckDB Worker

By default every PostgreSQL backend embeds its own DuckDB instance, so each
connection pays for its own DuckDB startup, threads, memory and caches. With
`ducklake.use_shared_worker = on`, eligible read-only queries are instead
dispatched to one background worker per database (`pg_ducklake duckdb worker`
in `pg_stat_activity`) that hosts a single DuckDB engine shared by all
backends. The worker starts on the first dispatch and keeps running. Dispatch
needs `pg_ducklake` in `shared_preload_libraries` (it registers shared memory
at startup).

A dispatched query is planned, explained and run by the worker, so a backend
whose queries are all dispatched never creates a DuckDB instance of its own.
The first statement that is not eligible (see below) creates one, and the
backend keeps it until it exits.

The worker never reads PostgreSQL tables itself. The DuckLake metadata SQL a
query needs is sent back to the dispatching backend, which runs it inside its
own transaction and snapshot exactly as it would in-process, so permissions and
visibility are unchanged.

```sql
SET ducklake.use_shared_worker = on;
SELECT count(*) FROM my_ducklake_table;   -- planned and run in the worker
```

## What is dispatched

A query runs in the worker only when all of the following hold:

- it is a plain `SELECT` (no `INSERT`/`UPDATE`/`DELETE`, DDL, `COPY`, or
  data-modifying CTE);
- it references no PostgreSQL relation: heap tables, temporary tables, views
  over them and DuckLake foreign tables keep the whole query in-process;
- it calls no ducklake-only function (`ducklake.query()`, snapshot or
  maintenance functions, ...);
- the backend's own DuckDB instance has no open transaction, that is, the
  transaction has not written to a DuckLake table.

`EXPLAIN` and `EXPLAIN ANALYZE` of such a query show the worker's plan.

Everything else runs in-process, exactly as with
`ducklake.use_shared_worker = off`.

### Transaction blocks

Statements of a transaction block are dispatched one by one until the
transaction writes; from then on it reads its own writes in-process. Each
dispatched statement reads the DuckLake snapshot visible to the backend's
PostgreSQL snapshot, so it follows the isolation level: under `READ COMMITTED`
every statement sees the latest commit, under `REPEATABLE READ` the whole
transaction keeps its first snapshot. In-process, a transaction block pins the
DuckLake snapshot of its first DuckDB statement at every isolation level.

### One catalog per backend

The worker attaches the DuckLake once for every backend that dispatches to it,
and a backend's queries only use its own attach. DuckLake caches schemas, table
statistics and file lists per attach, so the backends share the engine, its
threads and its memory, but never a cached view of the catalog. A backend's
first dispatch pays for the attach, the worker drops it once the backend has
exited, and a backend that rolls back a transaction which had written before
dispatching gets a fresh one. Secrets are still shared by the whole engine.

## Settings

| GUC | Purpose |
| :-- | :------ |
| [`ducklake.use_shared_worker`](settings.md#ducklakeuse_shared_worker) | Enable dispatch for this session |
| [`ducklake.max_worker_sessions`](settings.md#ducklakemax_worker_sessions) | Concurrent dispatched queries; further dispatches wait |
| [`ducklake.worker_threads`](settings.md#ducklakeworker_threads) | DuckDB threads of the worker's engine |
| [`ducklake.worker_memory_limit`](settings.md#ducklakeworker_memory_limit) | Memory limit of the worker's engine |
| [`ducklake.worker_temp_directory`](settings.md#ducklakeworker_temp_directory) | Spill directory for the worker's engine |
| [`ducklake.worker_page_size`](settings.md#ducklakeworker_page_size) | Size of one result page |
| [`ducklake.worker_arena_pages`](settings.md#ducklakeworker_arena_pages) | Result pages shared by all dispatched queries |
| [`ducklake.worker_reserved_pages`](settings.md#ducklakeworker_reserved_pages) | Pages reserved for each dispatched query |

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

- Only read-only `SELECT` statements are dispatched (see above); a backend
  that writes, runs DDL or joins PostgreSQL tables creates its own DuckDB
  instance.
- Planning costs one extra round trip to the worker per plan.
- Inlined rows of a table are shipped whole from the backend to the worker
  for each query that reads them.
- The worker's S3/Azure secrets come from the user mappings visible to the
  bootstrap superuser, i.e. `PUBLIC` mappings on the `ducklake_secret` servers.
  Per-user mappings are not honored for dispatched queries.
- The worker keeps a connection to its database, so `DROP DATABASE` needs
  `WITH (FORCE)` or terminating the worker first.
