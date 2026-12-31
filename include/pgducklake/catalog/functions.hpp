#pragma once

#include "pgducklake/pg/declarations.hpp"

namespace duckdb {
class ExtensionLoader;
}

namespace pgducklake {

void RegisterDucklakeFunctions(duckdb::ExtensionLoader &loader);

/* True for ducklake-schema functions (prosrc='ducklake_only_function') that
 * must run in DuckDB; the C stub errors when called directly. */
bool IsDucklakeOnlyFunction(Oid funcid);

/* Tree walker: true if a FuncExpr or Aggref anywhere under `node` is a ducklake-only function. */
bool QueryReferencesDucklakeOnlyFunc(Node *node, void *context);

} // namespace pgducklake
