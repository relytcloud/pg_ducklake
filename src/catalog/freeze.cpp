/*
 * freeze.cpp -- Export DuckLake metadata to a standalone .ducklake file.
 *
 * Copies every ducklake_* metadata table (see metadata_tables[] below) from
 * PostgreSQL into a new DuckDB database file, producing a "frozen" snapshot
 * that DuckDB clients can query directly without PostgreSQL.
 *
 * Usage:
 *   CALL ducklake.freeze('/path/to/output.ducklake');
 */

#include "pgducklake/constants.hpp"
#include "pgducklake/worker/duckdb_manager.hpp"
#include "pgducklake/worker/ducklake_worker.hpp"
#include "pgducklake/worker/file_access.hpp"

#include <duckdb/common/string_util.hpp>
#include <duckdb/parser/keyword_helper.hpp>

#include "pgducklake/pg/cpp_wrapper.hpp"

extern "C" {
#include "postgres.h"

#include "catalog/namespace.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/lsyscache.h"
}

namespace pgducklake {

// Must match the tables created by ducklake's InitializeDatabase() in
// third_party/ducklake/src/storage/ducklake_metadata_manager.cpp.
static const char *metadata_tables[] = {
    "ducklake_metadata",
    "ducklake_snapshot",
    "ducklake_snapshot_changes",
    "ducklake_schema",
    "ducklake_table",
    "ducklake_view",
    "ducklake_tag",
    "ducklake_column_tag",
    "ducklake_data_file",
    "ducklake_file_column_stats",
    "ducklake_delete_file",
    "ducklake_column",
    "ducklake_table_stats",
    "ducklake_table_column_stats",
    "ducklake_partition_info",
    "ducklake_partition_column",
    "ducklake_file_partition_value",
    "ducklake_files_scheduled_for_deletion",
    "ducklake_inlined_data_tables",
    "ducklake_column_mapping",
    "ducklake_name_mapping",
    "ducklake_schema_versions",
    "ducklake_macro",
    "ducklake_macro_impl",
    "ducklake_macro_parameters",
    "ducklake_sort_info",
    "ducklake_sort_expression",
    "ducklake_file_variant_stats",
    "ducklake_view_column_tag",
};

/* Per backend: in the shared worker every backend sees the attach. */
static std::string
FrozenDB() {
	return duckdb::StringUtil::Format("__pgducklake_frozen_%d__", (int)MyProcPid);
}

static void
DetachFrozenDB() {
	auto detach = "DETACH " + FrozenDB();
	try {
		QueryInWorker(detach);
	} catch (const std::exception &) {
		// Best-effort: the DB may not be attached.
	}
}

static void
FreezeFail(const char *step, const std::exception &e) {
	auto error_fields = pgducklake::pg::GetErrorFields(e);
	auto message = DuckDBErrorMessage(e);
	DetachFrozenDB();
	ereport(ERROR, (pgducklake::pg::AddErrorFields(error_fields),
	                errmsg("failed to freeze DuckLake at %s: %s", step, message.c_str())));
}

} // namespace pgducklake

extern "C" {

DECLARE_PG_FUNCTION(ducklake_freeze) {
	if (PG_ARGISNULL(0))
		elog(ERROR, "output_path cannot be NULL");

	char *output_path = text_to_cstring(PG_GETARG_TEXT_PP(0));
	pgducklake::CheckPathAccess(output_path, pgducklake::FILE_ACCESS_WRITE, "freeze to a server file");

	// Caller must flush inlined data (ducklake.flush_inlined_data()) in a separate
	// top-level statement first, so the catalog cache refreshes before this copy.
	std::string batch;
	auto frozen_db = pgducklake::FrozenDB();
	batch += duckdb::StringUtil::Format("ATTACH %s AS %s;\n", duckdb::KeywordHelper::WriteQuoted(output_path).c_str(),
	                                    frozen_db);
	Oid metadata_schema = get_namespace_oid(PGDUCKLAKE_PG_SCHEMA, false);
	for (auto &table : pgducklake::metadata_tables) {
		// A catalog in an older format lacks the tables later formats added.
		if (!OidIsValid(get_relname_relid(table, metadata_schema))) {
			continue;
		}
		bool empty = (strcmp(table, "ducklake_files_scheduled_for_deletion") == 0 ||
		              strcmp(table, "ducklake_inlined_data_tables") == 0);
		// The worker has no catalog of PostgreSQL tables; its backend reads them for it.
		batch +=
		    duckdb::StringUtil::Format("CREATE TABLE %s.main.%s AS SELECT * FROM pgducklake_metadata_table('%s')%s;\n",
		                               frozen_db, table, table, empty ? " WHERE false" : "");
	}

	try {
		pgducklake::TrustedFileAccess trusted;
		pgducklake::QueryInWorker(batch);
	} catch (const std::exception &e) {
		pgducklake::FreezeFail("copy metadata", e);
	}

	pgducklake::DetachFrozenDB();

	PG_RETURN_VOID();
}
}
