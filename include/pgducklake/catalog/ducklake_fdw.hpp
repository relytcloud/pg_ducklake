#pragma once

#include "pgducklake/pg/declarations.hpp"

namespace pgducklake {
void RegisterForeignTablesInQuery(Query *query);
bool QueryReferencesDucklakeForeignTable(Query *query);
bool IsDucklakeForeignTable(Oid relid);
// DuckDB-qualified name of a ducklake_fdw foreign table (palloc'd), or nullptr for any other relation.
char *GetDucklakeForeignTableName(Oid relid);
// ProcessUtility hook, before anything else: infers the columns of a CREATE FOREIGN TABLE without any on a
// ducklake_fdw server (on a copy of a read-only tree) and captures the server of a secret DDL statement.
void PrepareForeignUtility(PlannedStmt *&pstmt, bool &read_only_tree);
} // namespace pgducklake
