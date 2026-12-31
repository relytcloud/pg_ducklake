# Settings

pg_ducklake has two kinds of settings:

- **PostgreSQL GUCs** -- set via `SET` or `postgresql.conf`
- **DuckLake catalog options** -- set via `CALL ducklake.set_option(name, value [, scope])`

Use `SELECT * FROM ducklake.options()` to list all DuckLake catalog options and their current values.

## PostgreSQL GUCs

| Name | Default | Access |
| :--- | :------ | :----- |
| [`ducklake.allowed_directories`](#ducklakeallowed_directories) | `""` | Reload (`SIGHUP`) |
| [`ducklake.azure_transport_option_type`](#ducklakeazure_transport_option_type) | `""` | Superuser-only |
| [`ducklake.default_table_path`](#ducklakedefault_table_path) | `""` | Per-session |
| [`ducklake.enable_direct_insert`](#ducklakeenable_direct_insert) | `true` | Per-session |
| [`ducklake.enable_metadata_sync`](#ducklakeenable_metadata_sync) | `true` | Per-session |
| [`ducklake.maintenance_cleanup_old_files`](#ducklakemaintenance_cleanup_old_files) | `false` | Reload (`SIGHUP`) |
| [`ducklake.maintenance_enabled`](#ducklakemaintenance_enabled) | `true` | Reload (`SIGHUP`) |
| [`ducklake.maintenance_expire_snapshots`](#ducklakemaintenance_expire_snapshots) | `true` | Reload (`SIGHUP`) |
| [`ducklake.maintenance_flush_inlined_data`](#ducklakemaintenance_flush_inlined_data) | `true` | Reload (`SIGHUP`) |
| [`ducklake.maintenance_flush_volatile_buffer`](#ducklakemaintenance_flush_volatile_buffer) | `true` | Reload (`SIGHUP`) |
| [`ducklake.maintenance_max_workers`](#ducklakemaintenance_max_workers) | `3` | Requires restart |
| [`ducklake.maintenance_naptime`](#ducklakemaintenance_naptime) | `60` | Reload (`SIGHUP`) |
| [`ducklake.max_worker_sessions`](#ducklakemax_worker_sessions) | `8` | Reload (`SIGHUP`) |
| [`ducklake.native_writer_max_retry_count`](#native-writer-retry-settings) | `10` | Per-session |
| [`ducklake.native_writer_reservation_queue`](#ducklakenative_writer_reservation_queue) | `true` | Per-session |
| [`ducklake.native_writer_reservation_queue_capacity`](#ducklakenative_writer_reservation_queue_capacity) | `256` | Requires restart; superuser only |
| [`ducklake.native_writer_reservation_queue_wait_ms`](#ducklakenative_writer_reservation_queue_wait_ms) | `10ms` | Per-session |
| [`ducklake.native_writer_retry_backoff`](#native-writer-retry-settings) | `1.5` | Per-session |
| [`ducklake.native_writer_retry_wait_ms`](#native-writer-retry-settings) | `1ms` | Per-session |
| [`ducklake.reader_role`](#ducklakereader_role) | `"ducklake_reader"` | Requires restart |
| [`ducklake.superuser_role`](#ducklakesuperuser_role) | `"ducklake_superuser"` | Requires restart |
| [`ducklake.test_native_writer_fault`](#ducklaketest_native_writer_fault) | `off` | Superuser by default; test use |
| [`ducklake.test_native_writer_force_client_retry_before_rebase`](#ducklaketest_native_writer_force_client_retry_before_rebase) | `off` | Superuser by default; test use |
| [`ducklake.vacuum_delete_threshold`](#ducklakevacuum_delete_threshold) | `0.1` | Per-session |
| [`ducklake.worker_arena_pages`](#ducklakeworker_arena_pages) | `64` | Reload (`SIGHUP`) |
| [`ducklake.worker_duckdb_settings`](#ducklakeworker_duckdb_settings) | `""` | Superuser-only; per database |
| [`ducklake.worker_memory_limit`](#ducklakeworker_memory_limit) | `0` | Reload (`SIGHUP`) |
| [`ducklake.worker_oom_score_adj`](#ducklakeworker_oom_score_adj) | `""` | Reload (`SIGHUP`) |
| [`ducklake.worker_page_size`](#ducklakeworker_page_size) | `1MB` | Reload (`SIGHUP`) |
| [`ducklake.worker_reserved_pages`](#ducklakeworker_reserved_pages) | `1` | Reload (`SIGHUP`) |
| [`ducklake.worker_temp_directory`](#ducklakeworker_temp_directory) | `""` | Reload (`SIGHUP`) |
| [`ducklake.worker_threads`](#ducklakeworker_threads) | `-1` | Reload (`SIGHUP`) |
| [`ducklake.writer_role`](#ducklakewriter_role) | `"ducklake_writer"` | Requires restart |

## DuckLake Catalog Options

Defaults and scopes track the upstream
[DuckLake configuration reference](https://ducklake.select/docs/stable/duckdb/usage/configuration).
Every option can be scoped global, schema, or table (most specific wins).

| Name | Default |
| :--- | :------ |
| [`auto_compact`](#auto_compact) | `true` |
| [`created_by`](#created_by) | -- |
| [`data_inlining_row_limit`](#data_inlining_row_limit) | `10` |
| [`data_path`](#data_path) | -- |
| [`delete_older_than`](#delete_older_than) | -- |
| [`expire_older_than`](#expire_older_than) | -- |
| [`hive_file_pattern`](#hive_file_pattern) | `true` |
| [`parquet_compression`](#parquet_compression) | `snappy` |
| [`parquet_compression_level`](#parquet_compression_level) | `3` |
| [`parquet_row_group_size`](#parquet_row_group_size) | `122880` |
| [`parquet_row_group_size_bytes`](#parquet_row_group_size_bytes) | -- |
| [`parquet_version`](#parquet_version) | `1` |
| [`per_thread_output`](#per_thread_output) | `false` |
| [`require_commit_message`](#require_commit_message) | `false` |
| [`rewrite_delete_threshold`](#rewrite_delete_threshold) | `0.95` |
| [`sort_on_insert`](#sort_on_insert) | `true` |
| [`target_file_size`](#target_file_size) | `512MB` |

## Detailed Descriptions

### PostgreSQL GUCs

### `ducklake.azure_transport_option_type`

Sets the `azure_transport_option_type` setting for the DuckDB Azure extension. Set it to `'curl'` to work around [issue #882](https://github.com/duckdb/pg_duckdb/issues/882). The shared worker reads the setting, so set it in `postgresql.conf`, with `ALTER SYSTEM` or with `ALTER DATABASE ... SET`; a value set with `SET` in a session does not reach the worker. It is applied once the Azure extension is loaded.

- **Default**: `""` (empty string)
- **Access**: Superuser-only

### `ducklake.default_table_path`

Default directory path for DuckLake tables. If set, tables will be created under this path. Supports cloud storage paths (e.g., `s3://my-bucket/prefix/`). A local path is resolved on the database server; outside the DuckLake data directories, creating a table under it requires the privileges of `pg_write_server_files` (see [access_control.md](access_control.md#who-decides-where-table-data-lives)).

- **Default**: `""` (empty -- uses the catalog's [data path](#data_path), `pg_ducklake/<database oid>` under the PostgreSQL data directory after a fresh install)
- **Access**: Per-session

### `ducklake.maintenance_enabled`

Enable the background maintenance worker. When enabled, a launcher process periodically spawns workers that run the full maintenance pipeline (flush inlined data, rewrite data files, merge adjacent files, expire snapshots, cleanup old files) on every database with pg_ducklake installed.

- **Default**: `true`
- **Access**: Reload (`SIGHUP`)

### `ducklake.maintenance_naptime`

Seconds between maintenance cycles. The launcher sleeps this long between scans of `pg_database`.

- **Default**: `60`
- **Range**: 1 -- 86400
- **Access**: Reload (`SIGHUP`)

### `ducklake.maintenance_max_workers`

Maximum number of concurrent maintenance workers across all databases.

- **Default**: `3`
- **Range**: 1 -- 8
- **Access**: Requires restart

### `ducklake.maintenance_flush_inlined_data`

Flush inlined data to Parquet files during background maintenance. Disable to skip this step if inlined data should remain in the metadata catalog.

- **Default**: `true`
- **Access**: Reload (`SIGHUP`)

### `ducklake.maintenance_flush_volatile_buffer`

Flush the volatile buffer of every table created `WITH (ducklake.volatile_buffer = true)` during background maintenance, before inlined data is flushed. Disable to flush only with `CALL ducklake.flush_volatile_buffer()`.

- **Default**: `true`
- **Access**: Reload (`SIGHUP`)

### `ducklake.maintenance_expire_snapshots`

Expire old snapshots during background maintenance. The retention window is controlled by the `expire_older_than` DuckLake catalog option.

- **Default**: `true`
- **Access**: Reload (`SIGHUP`)

### `ducklake.maintenance_cleanup_old_files`

Clean up unreferenced data files from storage during background maintenance.
Only files unreferenced for longer than the [`delete_older_than`](#delete_older_than)
option are removed.

- **Default**: `false`
- **Access**: Reload (`SIGHUP`)

### `ducklake.vacuum_delete_threshold`

Minimum fraction of deleted rows before the background maintenance worker rewrites a data file. This GUC applies only to the worker. A direct `CALL ducklake.rewrite_data_files()` does not consult this GUC; it uses the DuckLake catalog option `rewrite_delete_threshold` instead. Note: `VACUUM` on DuckLake tables is a no-op; compaction is handled by the background maintenance worker.

- **Default**: `0.1`
- **Range**: 0.0 -- 1.0
- **Access**: Per-session

### `ducklake.enable_direct_insert`

Enable the PostgreSQL-native writer for supported `INSERT ... VALUES` and
`INSERT ... SELECT UNNEST($n)` statements. It is used only for a single
implicit `READ COMMITTED` statement and writes in the backend, without the
[shared DuckDB worker](shared_worker.md). Explicit transactions and
unsupported INSERT shapes are sent to the worker, DuckDB's transaction-aware
path. Parameterized
`UNNEST` is the exception: DuckDB cannot bind PostgreSQL parameters in this
shape, so it fails with SQLSTATE `0A000` (`FEATURE_NOT_SUPPORTED`) and the
message
`parameterized UNNEST is not supported by the DuckDB fallback for DuckLake INSERT`
if the native writer is disabled, the statement runs in an
explicit transaction, or the native writer otherwise declines it. Tables with
PostgreSQL triggers, rules, or row-level security are rejected. Source relation
permissions are enforced recursively, and source row-level security is
rejected, because DuckDB cannot preserve
those PostgreSQL-only semantics. Prepared UNNEST parameters are bound when the
plan executes, including generic plans. Multiple target-list UNNEST calls run in
lockstep to the longest array and NULL-pad shorter, empty, or NULL arrays; an
all-empty batch publishes no snapshot.

- **Default**: `true`
- **Access**: Per-session

### `ducklake.native_writer_reservation_queue`

Use a process-shared, per-catalog ticket queue to speculatively assign snapshot
order and per-table row-ID ranges to native writers. Publishers wait in ticket
order, but every publisher still reloads protocol metadata and claims the
standard snapshot primary key. Queue loss, invalidation, cancellation, backend
exit, non-native commits, and wait-cap expiration fall back to the normal rebase
path. The bounded-progress deadline prevents a stalled same- or cross-table
head from indefinitely delaying followers.

- **Default**: `true`
- **Access**: Per-session

### `ducklake.native_writer_reservation_queue_capacity`

Set the process-shared reservation capacity. Invalid and dead-transaction slots
are reclaimed before a full queue falls back to ordinary optimistic
publication.

- **Default**: `256`
- **Access**: Requires restart; superuser only

### `ducklake.native_writer_reservation_queue_wait_ms`

Bound the time a reservation may wait without predecessor progress during
same-table row-ID assignment or publication ordering. Each time the blocking
predecessor advances, the deadline resets; a single stalled predecessor cannot
reset its own deadline. The effective interval is the smaller of this cap and
the retry wait/backoff budget. A zero value disables waiting. On expiration,
the writer abandons its speculative reservation and immediately continues
through ordinary optimistic publication; metadata reload and the snapshot
primary-key claim remain authoritative. The condition-variable wait is
interruptible by cancellation and statement timeout.

- **Default**: `10ms`
- **Range**: 0 -- 60000ms
- **Access**: Per-session

### Native writer retry settings

`ducklake.native_writer_max_retry_count`,
`ducklake.native_writer_retry_wait_ms`, and
`ducklake.native_writer_retry_backoff` bound and pace snapshot-claim retries.
Queue waits remain interruptible and do not bypass statement cancellation.

- **Defaults**: `10`, `1ms`, and `1.5`
- **Access**: Per-session

### `ducklake.test_native_writer_fault`

Test-only fault injection for the native inline publication protocol. The
accepted values are `off`, `after_prewrite`, `after_claim`, `after_retag`,
`after_table_stats`, `after_column_stats`, `after_change_record`, and
`after_publication`. The setting is hidden from `SHOW ALL` and the sample
configuration and must remain `off` outside controlled validation tests.

- **Default**: `off`
- **Access**: Superuser by default; on PostgreSQL 15 and later, a superuser can
  delegate access with `GRANT SET ON PARAMETER
  ducklake.test_native_writer_fault TO role_name`

### `ducklake.test_native_writer_force_client_retry_before_rebase`

Test-only switch for the native writer: when a publication finds that another
snapshot was committed since the statement started, fail the statement so the
client has to retry it, instead of rebasing. Hidden from `SHOW ALL` and the
sample configuration; must remain `off` outside controlled validation tests.

- **Default**: `off`
- **Access**: Superuser by default, as for `ducklake.test_native_writer_fault`

### `ducklake.enable_metadata_sync`

Mirror DDL that external DuckDB clients commit into the PostgreSQL catalog. A DuckDB client that attaches the DuckLake catalog directly (`ATTACH 'ducklake:postgres:...'`) creates and drops tables without PostgreSQL seeing a statement. When enabled (default), a constraint trigger on `ducklake.ducklake_snapshot`, deferred to the client's `COMMIT`, then

- creates a `USING ducklake` table, and its schema if missing, for each table the commit created, and drops the PostgreSQL table of each table it dropped. A renamed table is dropped and created under its new name. One transaction with several DDL statements is mirrored as a whole; a rolled back one not at all.
- creates, replaces or drops the `ducklake_sorted` index of a table whose sort keys the commit set or reset. A sort key that is not a plain column is skipped with a warning.

Column changes (`ADD COLUMN`, `DROP COLUMN`, `RENAME COLUMN`), views, comments and schemas without tables are not mirrored. Commits made through pg_ducklake are never mirrored: they come from the PostgreSQL catalog, except for DDL in `ducklake.raw_query()`, whose tables exist in DuckLake only.

The sync is part of the client's transaction and runs as the role the client connected with, so it can fail the commit:

| Situation | Result |
|---|---|
| The role may not run the statement (no `CREATE` on the schema, or on the database for a new schema; not the owner of the table to drop or to index) | The commit fails with PostgreSQL's error; see [access_control.md](access_control.md#external-duckdb-clients) |
| Other objects, such as a view, depend on the table to drop | The commit fails |
| A lock is not granted within `deadlock_timeout` (or `lock_timeout`, if shorter), for example to drop a table that a running statement or an open transaction uses | The commit fails with a lock timeout. The sync does not wait longer because the client has claimed its snapshot by then and every other DuckLake commit waits for it |
| A relation of the table's name exists and is not a DuckLake table | Warning; the relation is left alone and the DuckLake table is not visible in PostgreSQL |
| A column type PostgreSQL has no match for | The column is created as `text` |
| A sort key PostgreSQL cannot hold as an index | Warning; the table gets no `ducklake_sorted` index |

A transaction that runs `SET CONSTRAINTS ALL IMMEDIATE` before it writes its commit is not mirrored; DuckDB does not issue it.

The setting is read in the session that commits, so switch it off where the external clients connect, for example with `ALTER ROLE ... SET` or `ALTER DATABASE ... SET`. A catalog created before 1.2.0 mirrors what external clients commit only after `ALTER EXTENSION pg_ducklake UPDATE`.

- **Default**: `true`
- **Access**: Per-session

### `ducklake.superuser_role`

Role with full DDL + DML access to DuckLake tables. Created during `CREATE EXTENSION` if it does not exist. Set to empty string to skip.

- **Default**: `"ducklake_superuser"`
- **Access**: Requires restart (superuser-only)

### `ducklake.writer_role`

Role with DML access (SELECT/INSERT/UPDATE/DELETE) to DuckLake tables. Created during `CREATE EXTENSION` if it does not exist. Set to empty string to skip.

- **Default**: `"ducklake_writer"`
- **Access**: Requires restart (superuser-only)

### `ducklake.reader_role`

Role with SELECT-only access to DuckLake tables. Created during `CREATE EXTENSION` if it does not exist. Set to empty string to skip.

- **Default**: `"ducklake_reader"`
- **Access**: Requires restart (superuser-only)

See [access_control.md](access_control.md) for role usage details.

The `ducklake.worker_*` settings and `ducklake.max_worker_sessions` configure the shared per-database DuckDB worker that runs every DuckDB statement; see [shared_worker.md](shared_worker.md).

### `ducklake.max_worker_sessions`

Maximum number of dispatched queries the shared worker serves concurrently; planning a query and running it each take a session. Further dispatches wait for a free session.

- **Default**: `8`
- **Range**: 1 -- 1024
- **Access**: Reload (`SIGHUP`)

### `ducklake.worker_threads`

Number of DuckDB threads of the shared worker's engine; `-1` uses DuckDB's default (all cores). Applied when the worker starts.

- **Default**: `-1`
- **Range**: -1 -- 1024
- **Access**: Reload (`SIGHUP`)

### `ducklake.worker_memory_limit`

Memory limit of the shared worker's DuckDB engine, in megabytes. Applied when the worker starts; the worker logs the limit it runs with.

With `0` the worker computes the limit when it starts: the memory the server may use (the physical memory, or the cgroup limit of a container if that is lower) minus `shared_buffers`, halved, and halved again for every other database whose worker is running at that moment. The first worker gets 1/2, the second 1/4, and so on, so that all workers together stay below what `shared_buffers` leaves; the limit is never below 64 MB. A server with several DuckLake databases of unequal weight is better served by explicit limits per server, or by `memory_limit` in [`ducklake.worker_duckdb_settings`](#ducklakeworker_duckdb_settings) per database.

The limit covers the buffers of DuckDB's operators and its caches. It does not cover everything the worker allocates (the threads' allocator caches, Parquet and HTTP buffers, the metadata of open files), nor the memory of the backends, so leave headroom: see [Memory](shared_worker.md#failures) for what happens beyond the limit and for the deployment settings that go with it.

- **Default**: `0`
- **Access**: Reload (`SIGHUP`)

### `ducklake.worker_oom_score_adj`

Linux only: the `oom_score_adj` (-1000 -- 1000) the shared worker writes for itself when it starts; empty leaves the value it inherits. A higher value makes the kernel's OOM killer prefer the worker, a lower one spares it. The kernel lets an unprivileged process lower its value only as far as a privileged process set it for the postmaster, so a negative value needs a postmaster started with one (see [Memory](shared_worker.md#failures)); a refused value is logged and the worker starts anyway. The worker logs the value it runs with.

- **Default**: `""` (empty string)
- **Access**: Reload (`SIGHUP`)

### `ducklake.allowed_directories`

Comma-separated list of absolute directory paths on the database server that count as DuckLake data directories in addition to the database's own directory, `pg_ducklake/<database oid>` under the PostgreSQL data directory. Below them every member of a DuckLake role may read and write files through DuckDB and store table data; everywhere else that takes `pg_read_server_files` / `pg_write_server_files` (see [access_control.md](access_control.md#server-files)). List the local directories that hold table data of roles without those privileges, and nothing that holds other files.

```
ducklake.allowed_directories = '/mnt/lake, /srv/shared/parquet'
```

A change applies once the worker has processed the reload, to statements dispatched after that. Symbolic links are resolved, in the listed directories and in the paths checked against them.

- **Default**: `""` (empty string)
- **Access**: Reload (`SIGHUP`)

### `ducklake.worker_temp_directory`

DuckDB temp directory of the shared worker's engine, where operators spill to disk instead of failing at the memory limit. Applied when the worker starts.

Empty uses `base/pgsql_tmp/pgsql_tmp_ducklake.<database oid>` in the PostgreSQL data directory: PostgreSQL removes what a crash left there when the server starts and leaves it out of base backups. The directory is on the volume of the data directory; name a directory on another volume if spilled data must not compete with tables (and with WAL, if `pg_wal` is on the same volume).

The size of the directory is limited by PostgreSQL's `temp_file_limit` as the worker sees it when it starts (the limit of one process, and the worker is one process for all sessions); with `temp_file_limit = -1` DuckDB's default applies, 90% of the space that is free on the volume. `max_temp_directory_size` in [`ducklake.worker_duckdb_settings`](#ducklakeworker_duckdb_settings) overrides both, and `temp_directory = ''` there disables spilling.

- **Default**: `""` (empty string)
- **Access**: Reload (`SIGHUP`)

### `ducklake.worker_duckdb_settings`

Engine-wide DuckDB settings of the shared worker's engine, as a list `name = value; name = value` with values written as in a DuckDB `SET` statement. Meant to be set per database; the worker of a database applies its list with `SET GLOBAL` when it starts, after `ducklake.worker_threads`, `ducklake.worker_memory_limit` and `ducklake.worker_temp_directory`, so a setting named in the list wins. After changing it, terminate the worker (`pg_terminate_backend()` on `ducklake.worker_stats().worker_pid`); the next dispatch starts a fresh one.

```sql
ALTER DATABASE mydb SET ducklake.worker_duckdb_settings =
    $$threads = 8; memory_limit = '16GB'; disabled_optimizers = 'late_materialization'$$;
```

Only engine-wide settings are accepted: the ones DuckDB can only set globally (`threads`, `memory_limit`, `disabled_optimizers`, `enable_external_access`, `lock_configuration`, ...) and a few that DuckDB lets a session set although the engine reads only the global value (`allocator_background_threads`, `allocator_flush_threshold`, `wal_autocheckpoint_entries`, ...). These are exactly the settings a backend may not change through `ducklake.raw_query()`. A session-scoped setting is refused here; each backend sets it for itself with `ducklake.raw_query('SET ...')`.

Validation happens in two steps. Setting the parameter fails on a malformed list, an unknown setting name, or a session-scoped DuckDB setting. A value DuckDB refuses, and the scope of an extension's setting, are only found when the worker starts: the worker then does not start, and every statement that needs it fails with `duckdb worker failed to start: ducklake.worker_duckdb_settings: cannot set "<name>": <reason>` until the parameter is corrected. Settings DuckDB only accepts before the engine is created (such as `allow_unsigned_extensions = true`) cannot be set this way.

The list cannot give a role access to server files: DuckDB's `enable_external_access`, `allowed_directories` and `allowed_paths` only restrict the engine further, for every role and for remote paths too, and are not what enforces the [server file rule](access_control.md#server-files); [`ducklake.allowed_directories`](#ducklakeallowed_directories) is the setting that opens a directory. Do not move the engine's own directories (`temp_directory`, `extension_directory`, `secret_directory`) into a DuckLake data directory, where every role could change their files.

`lock_configuration = true` is applied last, whatever its position. Backends can then no longer change any DuckDB setting, session-scoped ones included, except `schema`, `search_path` and the names listed in `allowed_configs`; the worker itself keeps applying each backend's time zone and default table path.

- **Default**: `""` (empty string)
- **Access**: Superuser-only (`ALTER DATABASE ... SET`, `ALTER SYSTEM` or `postgresql.conf`); its value is hidden from other roles. Applied when the worker starts.

### `ducklake.worker_page_size`

Size of one page of the shared worker's arena. Every row that crosses between a backend and the worker travels in a page: the worker writes result rows into pages and the backend reads them in place, and the backend writes the rows the worker asks for (heap table scans, DuckLake metadata, inlined rows) into pages that the worker reads in place. Rows that do not fit a page are split across pages; a single row larger than a page, and rows with nested types, are serialized through as many pages as they need. Applied when the worker starts.

- **Default**: `1MB`
- **Range**: `64kB` to `1GB`
- **Access**: Reload (`SIGHUP`)

### `ducklake.worker_arena_pages`

Number of pages in the shared worker's arena, shared by every dispatched query of the database and used for rows in both directions. Together with `ducklake.worker_page_size` it bounds the memory that rows in flight between backends and the worker can take; a query whose backend consumes slowly waits for a page instead of buffering. Applied when the worker starts.

- **Default**: `64`
- **Access**: Reload (`SIGHUP`)

### `ducklake.worker_reserved_pages`

Arena pages reserved for each dispatched query. A query is admitted only once that many pages are free for it, and it always makes progress on them, for its result and for the rows it reads from its backend at once, so a client that stops reading its result never blocks the other queries; the pages beyond `ducklake.max_worker_sessions` times this value are a shared overflow. A request for rows of a backend lends it several pages at once, and the rows are used in place, only within the query's share of the overflow, which is the overflow divided by `ducklake.max_worker_sessions`; otherwise it lends one page and the rows are copied out, so a larger overflow saves round trips and copies. Read each time a query is admitted.

- **Default**: `1`
- **Access**: Reload (`SIGHUP`)

### DuckLake Catalog Options

Set via `CALL ducklake.set_option(name, value [, scope])`. The optional `scope` parameter limits the option to a specific table (`'my_table'::regclass`) or schema (`'my_schema'::regnamespace`). Without `scope`, the option applies globally; the most specific scope set wins (table > schema > global).

These options are managed by the DuckLake catalog and stored in metadata tables, not in `postgresql.conf`.

### `auto_compact`

Whether a table is targeted when compaction runs without a specific table argument (e.g. by the background maintenance worker).

- **Default**: `true`

### `created_by`

Informational tag recording the tool that wrote the DuckLake. No functional effect.

- **Default**: unset

### `data_inlining_row_limit`

Number of rows to keep inlined in the metadata catalog before writing to Parquet files. Small inserts are stored inline for better performance; `0` disables inlining.

- **Default**: `10`

```sql
CALL ducklake.set_option('data_inlining_row_limit', 100);
CALL ducklake.set_option('data_inlining_row_limit', 50, 'my_table'::regclass);
```

### `data_path`

Directory where data files are written. Usually set per-session with the [`ducklake.default_table_path`](#ducklakedefault_table_path) GUC or per-table with `WITH (ducklake.table_path = ...)`.

- **Default**: unset

Without it, files go below the data path of the catalog, which `CREATE EXTENSION pg_ducklake` stores in `ducklake.ducklake_metadata` as an absolute path: `<data directory>/pg_ducklake/<oid of the database>/`. Schemas and tables are directories relative to it (`public/my_table/`). Each database of a cluster therefore has its own directory, and its roles reach only that one (see [access_control.md](access_control.md#server-files)).

The stored path is never changed for an existing catalog, and files are never moved:

- **A catalog created by pg_ducklake 1.1 or earlier** keeps `<data directory>/pg_ducklake/`, the directory all databases of a cluster shared then, and its files stay where they are. Its roles keep access to that directory, except to the directories of other databases in it.
- **`ALTER DATABASE ... RENAME`** changes nothing: the directory is named after the oid.
- **`DROP DATABASE`** leaves the directory behind. Note the oid (`SELECT oid FROM pg_database WHERE datname = ...`) before dropping and remove `pg_ducklake/<oid>` afterwards. `DROP EXTENSION` and `DROP TABLE` leave files behind as well, like any DuckLake table that is dropped before its files are cleaned up.
- **`CREATE DATABASE ... TEMPLATE`** of a database with DuckLake tables is not supported. The default `WAL_LOG` strategy fails; with `STRATEGY file_copy` the copy's catalog points at the directory of its template and the two databases share data files without knowing of each other. Orphan cleanup then refuses to run in both, and roles of the copy without the file roles cannot read its tables until the template's directory is in `ducklake.allowed_directories`; but when one of them drops a table or expires snapshots and cleans up old files, the files are gone for the other as well.
- **`pg_dump`** does not dump the catalog: restoring creates a new catalog with the data path of the database it is restored into and loads the rows again, without their snapshot history.
- **`pg_upgrade`**, a base backup and a physical standby carry the catalog as it is, with the absolute path it has stored. `pg_upgrade` does not copy the `pg_ducklake` directory: the upgraded catalog keeps pointing into the old data directory, which is outside the DuckLake data directories of the new cluster until it is listed in `ducklake.allowed_directories`, and must not be deleted.

`ducklake.cleanup_orphaned_files()` deletes every data file below the data path that the catalog does not know. It refuses to do so (SQLSTATE `55000`) where another database of the cluster may store files below the same path, since those would be deleted too:

- the data path is the shared `<data directory>/pg_ducklake/` and the cluster has another database besides `template0` and `template1`;
- the data path is the directory of another database that still exists (a copy made from a template), or another database that still exists has used the directory (the template of such a copy; a worker leaves a file `pg_ducklake_user.<oid>` in a directory it writes to that is not its own).

A remote data path, and a local one outside `pg_ducklake` that no other database of the cluster was seen using, is cleaned as before. `ducklake_delete_orphaned_files(..., dry_run => true)` through `ducklake.query()` lists the files in every case. Cleanup of old files, snapshot expiration and the maintenance worker only delete files the catalog lists, never by directory.

### `parquet_compression`

Compression algorithm for newly written Parquet files.

- **Default**: `snappy`
- **Values**: `uncompressed`, `snappy`, `gzip`, `zstd`, `brotli`, `lz4`, `lz4_raw`

### `parquet_compression_level`

Compression level (codec-specific, e.g., 1--22 for zstd).

- **Default**: `3`

### `parquet_version`

Parquet format version.

- **Default**: `1`
- **Values**: `1`, `2`

### `parquet_row_group_size`

Number of rows per Parquet row group.

- **Default**: `122880`

### `parquet_row_group_size_bytes`

Maximum size of a Parquet row group (e.g., `'64MB'`).

- **Default**: unset

### `target_file_size`

Target size for data files written by insertion and compaction (e.g., `'128MB'`).

- **Default**: `512MB`

### `per_thread_output`

Whether each thread outputs to separate files during parallel writes.

- **Default**: `false`

### `hive_file_pattern`

Whether partitioned data uses a Hive-style folder layout.

- **Default**: `true`

### `rewrite_delete_threshold`

Fraction of deleted rows (0.0--1.0) before a file is rewritten during maintenance.

- **Default**: `0.95`

### `sort_on_insert`

Whether `INSERT` sorts data according to the table's `SET SORTED BY` order.

- **Default**: `true`

### `require_commit_message`

Whether to require a commit message when creating snapshots.

- **Default**: `false`

### `delete_older_than`

Required age of unused files before cleanup removes them (e.g., `'24 hours'`).

- **Default**: `'2 days'`

### `expire_older_than`

Required age of snapshots before expiration (e.g., `'7 days'`).

- **Default**: unset
