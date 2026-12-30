#pragma once

#include "pgducklake/pg/declarations.hpp"

namespace pgducklake {

// Returns the DuckDB catalog name for table AM `am`, or nullptr if DuckDB does not manage its tables.
typedef const char *(*table_am_get_name_hook_t)(const TableAmRoutine *am);
extern table_am_get_name_hook_t table_am_get_name_hook;

const char *TableAmGetName(const TableAmRoutine *am);
const char *TableAmGetName(Oid relid);

} // namespace pgducklake
