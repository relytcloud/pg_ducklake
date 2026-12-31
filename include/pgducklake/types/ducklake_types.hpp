#pragma once

#include "pgducklake/pg/declarations.hpp"

namespace pgducklake {

// Cached; InvalidOid before CREATE EXTENSION runs.
Oid DucklakeNamespaceOid();
Oid DuckdbRowOid();
Oid UnresolvedTypeOid();
Oid DuckdbStructOid();
Oid VariantOid();

} // namespace pgducklake
