#pragma once

#include "duckdb.hpp"

#include "pgddb/pg/declarations.hpp"

#include "pgddb/utility/cpp_only_file.hpp" // Must be last include.

namespace pgddb {

extern bool explain_analyze;
extern duckdb::ProfilerPrintFormat explain_format;
extern bool explain_ctas;

PlannedStmt *PlanNode(Query *parse, int cursor_options, bool throw_error);
// The DuckDB SQL that runs for `query`.
std::string DeparseQuery(const Query *query);
bool IsPostgresTable(Oid relid);
bool IsPostgresInsert(const Query *query);
// Caller must ensure `query` modifies a Postgres table.
bool IsAllowedPostgresInsert(Query *query, bool throw_error = false);

} // namespace pgddb
