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
#include "pgducklake/duckdb_manager.hpp"
#include "pgducklake/metadata_schema.hpp"

#include <duckdb/common/string_util.hpp>
#include <duckdb/parser/keyword_helper.hpp>

#include "pgddb/utility/cpp_wrapper.hpp"

extern "C" {
#include "postgres.h"

#include "catalog/namespace.h"
#include "fmgr.h"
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

static constexpr const char *FROZEN_DB = "__pgducklake_frozen__";

static void
DetachFrozenDB() {
	auto detach = duckdb::StringUtil::Format("DETACH %s", FROZEN_DB);
	try {
		DuckDBQueryOrThrow(detach);
	} catch (const std::exception &) {
		// Best-effort: the DB may not be attached.
	}
}

static void
FreezeFail(const char *step, const char *error_msg) {
	DetachFrozenDB();
	ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
	                errmsg("failed to freeze DuckLake at %s: %s", step, error_msg ? error_msg : "unknown error")));
}

} // namespace pgducklake

extern "C" {

DECLARE_PG_FUNCTION(ducklake_freeze) {
	if (PG_ARGISNULL(0))
		elog(ERROR, "output_path cannot be NULL");

	char *output_path = text_to_cstring(PG_GETARG_TEXT_PP(0));

	// Caller must flush inlined data (ducklake.flush_inlined_data()) in a separate
	// top-level statement first, so pg_duckdb's catalog cache refreshes before this copy.
	std::string batch;
	batch += duckdb::StringUtil::Format("ATTACH %s AS %s;\n", duckdb::KeywordHelper::WriteQuoted(output_path).c_str(),
	                                    pgducklake::FROZEN_DB);

	Oid metadata_schema = pgducklake::MetadataSchemaOid();
	for (auto &table : pgducklake::metadata_tables) {
		// A catalog in an older format lacks the tables later formats added.
		if (!OidIsValid(get_relname_relid(table, metadata_schema))) {
			continue;
		}
		bool empty = (strcmp(table, "ducklake_files_scheduled_for_deletion") == 0 ||
		              strcmp(table, "ducklake_inlined_data_tables") == 0);
		batch += duckdb::StringUtil::Format("CREATE TABLE %s.main.%s AS SELECT * FROM pgduckdb.%s.%s%s;\n",
		                                    pgducklake::FROZEN_DB, table,
		                                    duckdb::SQLQuotedIdentifier::ToString(pgducklake::MetadataSchemaName()),
		                                    table, empty ? " WHERE false" : "");
	}

	try {
		pgducklake::DuckDBQueryOrThrow(batch);
	} catch (const std::exception &e) {
		pgducklake::FreezeFail("copy metadata", pgducklake::DuckDBErrorMessage(e).c_str());
	}

	pgducklake::DetachFrozenDB();

	PG_RETURN_VOID();
}
}
