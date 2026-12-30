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
// DuckDB catalog that deparsed queries name for DuckLake tables; nullptr restores the default.
void SetDeparseCatalog(const char *catalog);
bool IsPostgresTable(Oid relid);
bool IsPostgresInsert(const Query *query);
// Caller must ensure `query` modifies a Postgres table.
bool IsAllowedPostgresInsert(Query *query, bool throw_error = false);

// "ducklake" for the ducklake table AM, nullptr for any other (ducklake_table.cpp).
const char *TableAmGetName(const TableAmRoutine *am);
const char *TableAmGetName(Oid relid);

} // namespace pgducklake
