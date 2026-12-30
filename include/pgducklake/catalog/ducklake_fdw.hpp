#pragma once

#include "pgducklake/pg/declarations.hpp"

namespace pgducklake {
void RegisterForeignTablesInQuery(Query *query);
bool QueryReferencesDucklakeForeignTable(Query *query);
bool IsDucklakeForeignTable(Oid relid);
} // namespace pgducklake
