#pragma once

#include "duckdb.hpp"

#include "pgducklake/pg/declarations.hpp"

#include "pgducklake/pg/cpp_only_file.hpp" // Must be last include.

namespace pgducklake {

extern bool explain_analyze;
extern duckdb::ProfilerPrintFormat explain_format;

PlannedStmt *PlanNode(Query *parse, int cursor_options, bool throw_error);
// The DuckDB SQL that runs for `query`.
std::string DeparseQuery(const Query *query);
bool IsPostgresTable(Oid relid);
bool IsPostgresInsert(const Query *query);
// Caller must ensure `query` modifies a Postgres table.
bool IsAllowedPostgresInsert(Query *query, bool throw_error = false);

// Returns the DuckDB catalog name for table AM `am`, or nullptr if DuckDB does not manage its tables.
typedef const char *(*table_am_get_name_hook_t)(const TableAmRoutine *am);
extern table_am_get_name_hook_t table_am_get_name_hook;

const char *TableAmGetName(const TableAmRoutine *am);
const char *TableAmGetName(Oid relid);

} // namespace pgducklake
