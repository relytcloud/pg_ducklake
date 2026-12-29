/*
 * pgducklake.cpp -- PostgreSQL extension bootstrap entry points.
 */

#include "pgducklake/constants.hpp"
#include "pgducklake/duckdb_manager.hpp"
#include "pgducklake/direct_insert/native_inline_writer.hpp"
#include "pgducklake/direct_insert/native_writer_queue.hpp"
#include "pgducklake/metadata_schema.hpp"
#include "pgducklake/pgducklake_metadata_manager.hpp"

#include <storage/ducklake_metadata_manager.hpp>

#include "pgddb/pgddb_node.hpp"
#include "pgddb/utility/cpp_wrapper.hpp"

extern "C" {
#include "postgres.h"

#include "commands/extension.h"
#include "executor/spi.h"
#include "fmgr.h"
}

namespace pgducklake {

// Bootstrap entry points wired up by _PG_init; declared here since it is their only caller.
void InitGUCs();
void InitMaintenanceWorker();
void InitDirectInsertStatsShmem();
void InitDuckDBManager();
void RegisterDirectInsertNode();
void InitTableAmHook();
void InitHooks();
void InitVolatileBuffer();
void InitRuleutilsHooks();
void InitTypeHooks();
void RegisterXactCallback();
void InitFDW();
void InitSecrets();

} // namespace pgducklake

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
	// Register metadata manager factory in DuckLake's process-global registry.
	duckdb::DuckLakeMetadataManager::Register(PGDUCKLAKE_DUCKDB_CATALOG, pgducklake::PgDuckLakeMetadataManager::Create);
	pgducklake::InitGUCs();
	pgducklake::InitMaintenanceWorker();
	pgducklake::InitDirectInsertStatsShmem();
	pgducklake::InitNativeWriterStatsShmem();
	pgducklake::InitNativeWriterQueueShmem();
	pgducklake::InitDuckDBManager();
	pgddb::InitNode("DuckLakeScan");
	pgducklake::RegisterDirectInsertNode();
	pgducklake::InitTableAmHook();
	pgducklake::InitHooks();
	pgducklake::InitRuleutilsHooks();
	pgducklake::InitTypeHooks();
	// Mirror PG transaction events to DuckDB's DuckLake transaction.
	pgducklake::RegisterXactCallback();
	pgducklake::InitFDW();
	pgducklake::InitSecrets();
	pgducklake::InitVolatileBuffer();
}

/*
 * ducklake_initialize() -- SQL bootstrap run once during CREATE EXTENSION. It
 * forces DuckDB init (whose OnPostInit attaches the pgducklake DuckLake
 * catalog) and, on DROP+CREATE within one backend, re-attaches it.
 */
DECLARE_PG_FUNCTION(ducklake_initialize) {
	elog(LOG, "ducklake_initialize() called");

	if (!creating_extension) {
		ereport(ERROR,
		        (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("ducklake_initialize() can only be called during "
		                                                          "CREATE EXTENSION")));
	}

	pgducklake::CreateMetadataSchema();

	// First CREATE: SELECT 1 triggers Initialize() -> OnPostInit() -> attach. On
	// DROP+CREATE in one backend DuckDB is already alive, so OnPostInit does not
	// re-run and we must re-attach (the catalog was detached during DROP).
	bool duckdb_already_initialized = pgducklake::DuckDBManager::IsInitialized();

	pgducklake::DuckDBQueryOrThrow("SELECT 1");

	if (duckdb_already_initialized) {
		// A failed CREATE EXTENSION leaves its catalog attached.
		ducklake_detach_catalog();
		ducklake_attach_catalog();
	}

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
	int ret = SPI_execute(psprintf("SELECT value FROM %s.ducklake_metadata WHERE key = 'version' AND scope IS NULL",
	                               pgducklake::MetadataSchemaIdentifier()),
	                      true, 1);
	bool needs_migration = false;
	if (ret == SPI_OK_SELECT && SPI_processed == 1) {
		char *version = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
		needs_migration = version && strcmp(version, "1.0") == 0;
	}
	SPI_finish();
	if (!needs_migration) {
		PG_RETURN_VOID();
	}

	// The flag makes the attach done by DuckDB initialization migrate; scoped so an error cannot leak it.
	struct MigrateOnAttachScope {
		MigrateOnAttachScope() {
			pgducklake::migrate_catalog_on_attach = true;
		}
		~MigrateOnAttachScope() {
			pgducklake::migrate_catalog_on_attach = false;
		}
	} migrate_scope;

	/* Tables that the migration adds to an adopted catalog must outlive the extension. PostgreSQL
	 * resets creating_extension itself on error. */
	if (pgducklake::MetadataSchemaIsAdopted())
		creating_extension = false;

	if (pgducklake::DuckDBManager::IsInitialized()) {
		ducklake_detach_catalog();
		ducklake_attach_catalog(true);
	} else {
		pgducklake::DuckDBQueryOrThrow("SELECT 1");
	}
	creating_extension = true;

	PG_RETURN_VOID();
}

} // extern "C"
