/*
 * pgducklake.cpp -- PostgreSQL extension bootstrap entry points.
 */

#include "pgducklake/catalog/ducklake_fdw.hpp"
#include "pgducklake/catalog/ducklake_secret.hpp"
#include "pgducklake/constants.hpp"
#include "pgducklake/guc.hpp"
#include "pgducklake/worker/duckdb_manager.hpp"
#include "pgducklake/worker/duckdb_worker.hpp"
#include "pgducklake/worker/file_access.hpp"
#include "pgducklake/worker/metadata_manager.hpp"
#include "pgducklake/write/direct_insert.hpp"
#include "pgducklake/write/native_inline_writer.hpp"
#include "pgducklake/write/native_writer_queue.hpp"
#include "pgducklake/write/volatile_buffer.hpp"

#include <filesystem>

#include <storage/ducklake_metadata_manager.hpp>

#include "pgducklake/planner/custom_scan.hpp"
#include "pgducklake/pg/cpp_wrapper.hpp"

extern "C" {
#include "postgres.h"

#include "commands/extension.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "storage/ipc.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
}

namespace pgducklake {

// Defined in files without a header of their own.
void InitMaintenanceWorker();
size_t MaintenanceShmemSize();
void MaintenanceShmemInit();
void InitHooks();

} // namespace pgducklake

/* Attaches this backend's DuckLake catalog in the worker again. `migrate`: upgrade a 1.0-format catalog to
 * format 1.1 while attaching. */
static void
AttachCatalog(bool migrate = false) {
	duckdb::string options;
	if (migrate) {
		options += ", DUCKLAKE_VERSION '1.1', AUTOMATIC_MIGRATION true";
	} else if (creating_extension) {
		/* First-time init: pass DATA_PATH so DuckLake stores it in catalog metadata. */
		auto data_path = pgducklake::DatabaseDataDirectory();
		try {
			std::filesystem::create_directories(data_path);
		} catch (const std::filesystem::filesystem_error &e) {
			ereport(ERROR, (errcode(ERRCODE_IO_ERROR), errmsg("failed to create DuckLake data directory \"%s\": %s",
			                                                  data_path.c_str(), e.what())));
		}
		options += ", DATA_PATH '" + data_path + "'";
		/* The base install script creates a 1.0-format lake; the 1.1.0 upgrade script migrates it. */
		options += ", DUCKLAKE_VERSION '1.0'";
	}
	/* Other attaches omit DATA_PATH so DuckLake reads it from stored
	 * metadata, avoiding mismatch if the path was changed (e.g. to an S3 bucket). */
	try {
		pgducklake::ReattachWorkerCatalog(options);
	} catch (const std::exception &e) {
		ereport(ERROR, (pgducklake::DuckDBErrorFields(e),
		                errmsg("Failed to attach DuckLake catalog: %s", pgducklake::DuckDBErrorMessage(e).c_str())));
	}
}

#if PG_VERSION_NUM >= 150000
static shmem_request_hook_type prev_shmem_request_hook = nullptr;
#endif
static shmem_startup_hook_type prev_shmem_startup_hook = nullptr;

static void
ShmemRequest() {
#if PG_VERSION_NUM >= 150000
	if (prev_shmem_request_hook) {
		prev_shmem_request_hook();
	}
#endif
	RequestAddinShmemSpace(pgducklake::MaintenanceShmemSize());
	RequestAddinShmemSpace(pgducklake::DuckdbWorkerShmemSize());
	RequestAddinShmemSpace(pgducklake::DirectInsertStatsShmemSize());
	RequestAddinShmemSpace(pgducklake::NativeWriterStatsShmemSize());
	RequestAddinShmemSpace(pgducklake::NativeWriterQueueShmemSize());
}

static void
ShmemStartup() {
	if (prev_shmem_startup_hook) {
		prev_shmem_startup_hook();
	}
	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);
	pgducklake::MaintenanceShmemInit();
	pgducklake::DuckdbWorkerShmemInit();
	pgducklake::DirectInsertStatsShmemInit();
	pgducklake::NativeWriterStatsShmemInit();
	pgducklake::NativeWriterQueueShmemInit();
	LWLockRelease(AddinShmemInitLock);
}

extern "C" {

#ifdef PG_MODULE_MAGIC_EXT
#ifndef PG_DUCKLAKE_VERSION
// Fallback for static analysis; normally defined by the build system.
#define PG_DUCKLAKE_VERSION "unknown"
#endif
PG_MODULE_MAGIC_EXT(.name = "pg_ducklake", .version = PG_DUCKLAKE_VERSION);
#else
PG_MODULE_MAGIC;
#endif

void
_PG_init(void) {
	// The shared duckdb worker, which runs every DuckDB statement, needs shared memory.
	if (!process_shared_preload_libraries_in_progress) {
		ereport(ERROR, (errmsg("pg_ducklake needs to be loaded via shared_preload_libraries"),
		                errhint("Add pg_ducklake to shared_preload_libraries and restart the server.")));
	}

	// Register metadata manager factory in DuckLake's process-global registry.
	duckdb::DuckLakeMetadataManager::Register(PGDUCKLAKE_DUCKDB_CATALOG, pgducklake::PgDuckLakeMetadataManager::Create);
	pgducklake::InitGUCs();
#if PG_VERSION_NUM >= 150000
	prev_shmem_request_hook = shmem_request_hook;
	shmem_request_hook = ShmemRequest;
#else
	ShmemRequest();
#endif
	prev_shmem_startup_hook = shmem_startup_hook;
	shmem_startup_hook = ShmemStartup;
	pgducklake::InitMaintenanceWorker();
	pgducklake::InitDuckdbWorker();
	pgducklake::RegisterScanNode();
	pgducklake::RegisterDirectInsertNode();
	pgducklake::InitHooks();
	pgducklake::InitXactCallbacks();
	pgducklake::InitFDW();
	pgducklake::InitSecrets();
	pgducklake::InitVolatileBuffer();
}

/*
 * ducklake_initialize() -- SQL bootstrap run once during CREATE EXTENSION:
 * attaches this backend's DuckLake catalog in the shared worker, which creates
 * the DuckLake metadata.
 */
DECLARE_PG_FUNCTION(ducklake_initialize) {
	elog(LOG, "ducklake_initialize() called");

	if (!creating_extension) {
		ereport(ERROR,
		        (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("ducklake_initialize() can only be called during "
		                                                          "CREATE EXTENSION")));
	}

	if (pgducklake::PgDuckLakeMetadataManager::IsInitialized()) {
		ereport(ERROR,
		        (errcode(ERRCODE_DUPLICATE_SCHEMA), errmsg("DuckLake reserved schema \"ducklake\" is already in use")));
	}

	AttachCatalog();
	PG_RETURN_VOID();
}

/*
 * ducklake_upgrade_ducklake_1_0_to_1_1() -- run by the extension upgrade script. Migrates a
 * DuckLake catalog in the 1.0 format to format 1.1; a no-op otherwise.
 */
DECLARE_PG_FUNCTION(ducklake_upgrade_ducklake_1_0_to_1_1) {
	if (!creating_extension) {
		ereport(ERROR,
		        (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
		         errmsg("ducklake._upgrade_ducklake_1_0_to_1_1() can only be called during ALTER EXTENSION UPDATE")));
	}

	SPI_connect();
	int ret =
	    SPI_execute("SELECT value FROM ducklake.ducklake_metadata WHERE key = 'version' AND scope IS NULL", true, 1);
	bool needs_migration = false;
	if (ret == SPI_OK_SELECT && SPI_processed == 1) {
		char *version = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
		needs_migration = version && strcmp(version, "1.0") == 0;
	}
	SPI_finish();
	if (!needs_migration) {
		PG_RETURN_VOID();
	}

	AttachCatalog(true);
	PG_RETURN_VOID();
}

} // extern "C"
