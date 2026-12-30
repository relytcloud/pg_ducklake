#include "pgducklake/duckdb_worker.hpp"
#include "pgducklake/file_access.hpp"
#include "pgducklake/guc.hpp"
#include "pgducklake/maintenance_worker.hpp"

#include <climits>

extern "C" {
#include "postgres.h"

#include "utils/guc.h"
}

namespace pgducklake {

char *default_table_path = strdup("");
char *metadata_schema = strdup("ducklake");
char *allowed_directories = strdup("");
char *azure_transport_option_type = strdup("");
double vacuum_delete_threshold = 0.1;
bool enable_direct_insert = true;
bool ctas_skip_data = false;
bool native_writer_reservation_queue = true;
int native_writer_reservation_queue_capacity = 256;
int native_writer_reservation_queue_wait_ms = 10;
int native_writer_max_retry_count = 10;
int native_writer_retry_wait_ms = 1;
double native_writer_retry_backoff = 1.5;
bool test_native_writer_force_client_retry_before_rebase = false;
int native_writer_test_fault = NATIVE_WRITER_TEST_FAULT_OFF;

static const struct config_enum_entry native_writer_test_fault_options[] = {
    {"off", NATIVE_WRITER_TEST_FAULT_OFF, false},
    {"after_prewrite", NATIVE_WRITER_TEST_FAULT_AFTER_PREWRITE, false},
    {"after_claim", NATIVE_WRITER_TEST_FAULT_AFTER_CLAIM, false},
    {"after_retag", NATIVE_WRITER_TEST_FAULT_AFTER_RETAG, false},
    {"after_table_stats", NATIVE_WRITER_TEST_FAULT_AFTER_TABLE_STATS, false},
    {"after_column_stats", NATIVE_WRITER_TEST_FAULT_AFTER_COLUMN_STATS, false},
    {"after_change_record", NATIVE_WRITER_TEST_FAULT_AFTER_CHANGE_RECORD, false},
    {"after_publication", NATIVE_WRITER_TEST_FAULT_AFTER_PUBLICATION, false},
    {NULL, 0, false},
};

bool enable_metadata_sync = true;

char *superuser_role = strdup("ducklake_superuser");
char *writer_role = strdup("ducklake_writer");
char *reader_role = strdup("ducklake_reader");

bool maintenance_enabled = true;
int maintenance_naptime = 60;
int maintenance_max_workers = 3;
bool maintenance_flush_inlined_data = true;
bool maintenance_flush_volatile_buffer = true;
bool maintenance_expire_snapshots = true;
bool maintenance_cleanup_old_files = false;

int max_worker_sessions = 8;
int worker_threads = -1;
int worker_memory_limit = 0;
char *worker_temp_directory = strdup("");
char *worker_oom_score_adj = strdup("");
char *worker_duckdb_settings = strdup("");
int worker_page_size = 1024;
int worker_arena_pages = 64;
int worker_reserved_pages = 1;

static bool
CheckWorkerOomScoreAdjHook(char **newval, void **, GucSource) {
	if ((*newval)[0] == '\0') {
		return true;
	}
	char *end;
	long value = strtol(*newval, &end, 10);
	if (*end != '\0' || value < -1000 || value > 1000) {
		GUC_check_errdetail("The value must be empty or an integer between -1000 and 1000.");
		return false;
	}
	return true;
}

static bool
CheckWorkerDuckdbSettingsHook(char **newval, void **, GucSource) {
	auto problem = CheckWorkerDuckdbSettings(*newval);
	if (problem.empty()) {
		return true;
	}
	GUC_check_errdetail("%s", problem.c_str());
	return false;
}

static bool
CheckAllowedDirectoriesHook(char **newval, void **, GucSource) {
	auto problem = CheckAllowedDirectories(*newval);
	if (problem.empty()) {
		return true;
	}
	GUC_check_errdetail("%s", problem.c_str());
	return false;
}

void
InitGUCs() {
	DefineCustomStringVariable("ducklake.default_table_path",
	                           "Default directory path for DuckLake tables. If set, tables will be "
	                           "created under this path.",
	                           NULL, &default_table_path, "", PGC_USERSET, 0, NULL, NULL, NULL);

	DefineCustomStringVariable("ducklake.allowed_directories",
	                           "Server directories, besides the default data directory, that every DuckLake role "
	                           "may read and write through DuckDB.",
	                           "Comma-separated absolute paths. Outside them a statement touches local files only if "
	                           "its role has pg_read_server_files or pg_write_server_files.",
	                           &allowed_directories, "", PGC_SIGHUP, 0, CheckAllowedDirectoriesHook, NULL, NULL);
	DefineCustomStringVariable("ducklake.metadata_schema",
	                           "Schema that CREATE EXTENSION pg_ducklake creates for the DuckLake metadata tables.",
	                           "Has no effect once the extension is installed; see ducklake.metadata_schema() for the "
	                           "schema in use.",
	                           &metadata_schema, "ducklake", PGC_USERSET, 0, NULL, NULL, NULL);

	DefineCustomStringVariable("ducklake.azure_transport_option_type",
	                           "Set the azure_transport_option_type for DuckDB Azure extension. Can be used to "
	                           "work around issue #882: https://github.com/duckdb/pg_duckdb/issues/882",
	                           NULL, &azure_transport_option_type, "", PGC_SUSET, 0, NULL, NULL, NULL);

	DefineCustomRealVariable("ducklake.vacuum_delete_threshold",
	                         "Minimum fraction of deleted rows (0.0-1.0) before VACUUM rewrites a "
	                         "data file.",
	                         NULL, &vacuum_delete_threshold, 0.1, 0.0, 1.0, PGC_USERSET, 0, NULL, NULL, NULL);

	DefineCustomBoolVariable("ducklake.enable_direct_insert",
	                         "Enable the PostgreSQL-native writer for supported INSERT ... VALUES and "
	                         "INSERT ... SELECT UNNEST($n) statements.",
	                         NULL, &enable_direct_insert, true, PGC_USERSET, 0, NULL, NULL, NULL);

	DefineCustomBoolVariable("ducklake.native_writer_reservation_queue",
	                         "Use speculative process-shared publication and row-ID reservations.",
	                         "Reservations are performance hints; every write still validates DuckLake metadata and "
	                         "claims the snapshot primary key.",
	                         &native_writer_reservation_queue, true, PGC_USERSET, 0, NULL, NULL, NULL);

	DefineCustomIntVariable("ducklake.native_writer_reservation_queue_capacity",
	                        "Maximum number of process-shared native-writer reservations.",
	                        "A full queue safely falls back to ordinary optimistic publication.",
	                        &native_writer_reservation_queue_capacity, 256, 1, 256, PGC_POSTMASTER, GUC_SUPERUSER_ONLY,
	                        NULL, NULL, NULL);

	DefineCustomIntVariable("ducklake.native_writer_reservation_queue_wait_ms",
	                        "Maximum native-writer queue wait without predecessor progress.",
	                        "Each predecessor gets the smaller of this interruptible cap and the retry budget; "
	                        "expiration safely falls back to ordinary optimistic publication.",
	                        &native_writer_reservation_queue_wait_ms, 10, 0, 60000, PGC_USERSET, GUC_UNIT_MS, NULL,
	                        NULL, NULL);

	DefineCustomIntVariable("ducklake.native_writer_max_retry_count",
	                        "Maximum snapshot-claim retries for the PostgreSQL-native inline writer.", NULL,
	                        &native_writer_max_retry_count, 10, 0, 1000, PGC_USERSET, 0, NULL, NULL, NULL);

	DefineCustomIntVariable("ducklake.native_writer_retry_wait_ms",
	                        "Initial randomized wait between native-writer publication retries.", NULL,
	                        &native_writer_retry_wait_ms, 1, 0, 60000, PGC_USERSET, GUC_UNIT_MS, NULL, NULL, NULL);

	DefineCustomRealVariable("ducklake.native_writer_retry_backoff",
	                         "Exponential backoff factor for native-writer publication retries.", NULL,
	                         &native_writer_retry_backoff, 1.5, 1.0, 100.0, PGC_USERSET, 0, NULL, NULL, NULL);

	DefineCustomBoolVariable("ducklake.test_native_writer_force_client_retry_before_rebase",
	                         "Force test-only client retry when native-writer publication requires a rebase.",
	                         "Used to reproduce the historical insert-then-client-retry protocol.",
	                         &test_native_writer_force_client_retry_before_rebase, false, PGC_SUSET,
	                         GUC_NO_SHOW_ALL | GUC_NOT_IN_SAMPLE, NULL, NULL, NULL);

	DefineCustomEnumVariable("ducklake.test_native_writer_fault",
	                         "Inject a test-only native-writer failure at a publication boundary.",
	                         "For protocol validation only; superusers can select one deterministic fault point.",
	                         &native_writer_test_fault, NATIVE_WRITER_TEST_FAULT_OFF, native_writer_test_fault_options,
	                         PGC_SUSET, GUC_NO_SHOW_ALL | GUC_NOT_IN_SAMPLE, NULL, NULL, NULL);

	DefineCustomBoolVariable("ducklake.enable_metadata_sync",
	                         "Enable reverse metadata sync from DuckDB to PostgreSQL. "
	                         "When enabled (default), a snapshot trigger detects tables "
	                         "created or dropped by external DuckDB clients and syncs "
	                         "the corresponding pg_class entries. Disable this when all "
	                         "DDL and DML goes through PostgreSQL, to avoid the per-commit "
	                         "trigger overhead.",
	                         NULL, &enable_metadata_sync, true, PGC_USERSET, 0, NULL, NULL, NULL);

	DefineCustomStringVariable("ducklake.superuser_role",
	                           "Role with full DDL + DML access to DuckLake tables. "
	                           "Created during CREATE EXTENSION if it does not exist.",
	                           NULL, &superuser_role, "ducklake_superuser", PGC_POSTMASTER, GUC_SUPERUSER_ONLY, NULL,
	                           NULL, NULL);

	DefineCustomStringVariable("ducklake.writer_role",
	                           "Role with DML access (SELECT/INSERT/UPDATE/DELETE) to DuckLake tables. "
	                           "Created during CREATE EXTENSION if it does not exist.",
	                           NULL, &writer_role, "ducklake_writer", PGC_POSTMASTER, GUC_SUPERUSER_ONLY, NULL, NULL,
	                           NULL);

	DefineCustomStringVariable("ducklake.reader_role",
	                           "Role with SELECT-only access to DuckLake tables. "
	                           "Created during CREATE EXTENSION if it does not exist.",
	                           NULL, &reader_role, "ducklake_reader", PGC_POSTMASTER, GUC_SUPERUSER_ONLY, NULL, NULL,
	                           NULL);

	DefineCustomBoolVariable("ducklake.maintenance_enabled", "Enable the DuckLake background maintenance worker.", NULL,
	                         &maintenance_enabled, true, PGC_SIGHUP, 0, NULL, NULL, NULL);

	DefineCustomIntVariable("ducklake.maintenance_naptime", "Seconds between DuckLake maintenance cycles.", NULL,
	                        &maintenance_naptime, 60, 1, 86400, PGC_SIGHUP, GUC_UNIT_S, NULL, NULL, NULL);

	DefineCustomIntVariable(
	    "ducklake.maintenance_max_workers", "Maximum number of concurrent DuckLake maintenance workers.", NULL,
	    &maintenance_max_workers, 3, 1, DUCKLAKE_MAX_MAINTENANCE_WORKERS, PGC_POSTMASTER, 0, NULL, NULL, NULL);

	DefineCustomBoolVariable("ducklake.maintenance_flush_inlined_data",
	                         "Flush inlined data to Parquet files during maintenance.", NULL,
	                         &maintenance_flush_inlined_data, true, PGC_SIGHUP, 0, NULL, NULL, NULL);

	DefineCustomBoolVariable("ducklake.maintenance_flush_volatile_buffer",
	                         "Flush volatile buffers to DuckLake during maintenance.", NULL,
	                         &maintenance_flush_volatile_buffer, true, PGC_SIGHUP, 0, NULL, NULL, NULL);

	DefineCustomBoolVariable("ducklake.maintenance_expire_snapshots", "Expire old snapshots during maintenance.", NULL,
	                         &maintenance_expire_snapshots, true, PGC_SIGHUP, 0, NULL, NULL, NULL);

	DefineCustomBoolVariable("ducklake.maintenance_cleanup_old_files",
	                         "Clean up unreferenced data files during maintenance.", NULL,
	                         &maintenance_cleanup_old_files, false, PGC_SIGHUP, 0, NULL, NULL, NULL);

	DefineCustomIntVariable("ducklake.max_worker_sessions",
	                        "Maximum number of dispatched queries the shared DuckDB worker serves concurrently.",
	                        "Further dispatches wait for a free session.", &max_worker_sessions, 8, 1, 1024, PGC_SIGHUP,
	                        0, NULL, NULL, NULL);

	DefineCustomIntVariable(
	    "ducklake.worker_threads", "Number of DuckDB threads of the shared worker's engine (-1 = all cores).",
	    "Applied when the worker starts.", &worker_threads, -1, -1, 1024, PGC_SIGHUP, 0, NULL, NULL, NULL);

	DefineCustomIntVariable("ducklake.worker_memory_limit",
	                        "Memory limit of the shared worker's DuckDB engine (0 = a share of the memory that "
	                        "shared_buffers leaves).",
	                        "Applied when the worker starts.", &worker_memory_limit, 0, 0, INT_MAX, PGC_SIGHUP,
	                        GUC_UNIT_MB, NULL, NULL, NULL);

	DefineCustomStringVariable("ducklake.worker_temp_directory",
	                           "DuckDB temp directory of the shared worker's engine, where it spills under its "
	                           "memory limit (empty = a directory below base/pgsql_tmp).",
	                           "Applied when the worker starts.", &worker_temp_directory, "", PGC_SIGHUP, 0, NULL, NULL,
	                           NULL);

	DefineCustomStringVariable("ducklake.worker_oom_score_adj",
	                           "Linux oom_score_adj the shared worker gives itself (empty = unchanged).",
	                           "Applied when the worker starts.", &worker_oom_score_adj, "", PGC_SIGHUP, 0,
	                           CheckWorkerOomScoreAdjHook, NULL, NULL);

	DefineCustomStringVariable("ducklake.worker_duckdb_settings",
	                           "Engine-wide DuckDB settings of the shared worker, as \"name = value; ...\".",
	                           "Usually set per database with ALTER DATABASE. Applied when the worker starts.",
	                           &worker_duckdb_settings, "", PGC_SUSET, GUC_SUPERUSER_ONLY,
	                           CheckWorkerDuckdbSettingsHook, NULL, NULL);

	DefineCustomIntVariable("ducklake.worker_page_size", "Size of one page of the shared worker's arena.",
	                        "Every row that crosses between a backend and the worker is written into an arena "
	                        "page and read there by the other side. Applied when the worker starts.",
	                        &worker_page_size, 1024, 64, 1024 * 1024, PGC_SIGHUP, GUC_UNIT_KB, NULL, NULL, NULL);

	DefineCustomIntVariable("ducklake.worker_arena_pages", "Number of pages in the shared worker's arena.",
	                        "Bounds the memory rows in flight can take; sessions that outrun their backends wait "
	                        "for a page. Applied when the worker starts.",
	                        &worker_arena_pages, 64, 1, 1024 * 1024, PGC_SIGHUP, 0, NULL, NULL, NULL);

	DefineCustomIntVariable("ducklake.worker_reserved_pages", "Arena pages reserved for each dispatched query.",
	                        "A query is admitted only once its reserved pages are free and always makes progress on "
	                        "them; the remaining pages are a shared overflow.",
	                        &worker_reserved_pages, 1, 1, 1024, PGC_SIGHUP, 0, NULL, NULL, NULL);
}

} // namespace pgducklake
