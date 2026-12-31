#pragma once

#include <string>

#include "pgducklake/pg/declarations.hpp"

#include "pgducklake/pg/cpp_only_file.hpp" // Must be last include.

namespace pgducklake {

// A SELECT's result columns are cast to the types Postgres derived for the query, unless `duckdb_types`.
PlannedStmt *PlanNode(Query *parse, int cursor_options, bool throw_error, bool duckdb_types = false);
// The DuckDB SQL that runs for `query`.
std::string DeparseQuery(const Query *query);
// DuckDB catalog that deparsed queries name for DuckLake tables.
extern const char *deparse_catalog;
bool IsPostgresTable(Oid relid);
bool IsPostgresInsert(const Query *query);
// Caller must ensure `query` modifies a Postgres table.
bool IsAllowedPostgresInsert(Query *query, bool throw_error = false);

} // namespace pgducklake
