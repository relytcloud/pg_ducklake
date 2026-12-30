#pragma once

#include "pgducklake/pg/declarations.hpp"

namespace pgducklake {
void RegisterForeignTablesInQuery(Query *query);
bool QueryReferencesDucklakeForeignTable(Query *query);
bool IsDucklakeForeignTable(Oid relid);
// DuckDB-qualified name of a ducklake_fdw foreign table (palloc'd), or nullptr for any other relation.
char *GetDucklakeForeignTableName(Oid relid);
void InitFDW();
} // namespace pgducklake
