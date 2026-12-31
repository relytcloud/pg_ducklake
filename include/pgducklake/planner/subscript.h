#pragma once

extern "C" {
#include "postgres.h"

#include "nodes/subscripting.h"
}

namespace pgducklake {
namespace pg {

extern const SubscriptRoutines duckdb_row_subscript_routines;
extern const SubscriptRoutines duckdb_unresolved_type_subscript_routines;
extern const SubscriptRoutines duckdb_struct_subscript_routines;

} // namespace pg
} // namespace pgducklake
