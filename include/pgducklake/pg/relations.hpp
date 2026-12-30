#pragma once

#include "duckdb/parser/parsed_data/create_table_info.hpp"

#include "pgducklake/pg/declarations.hpp"

namespace pgducklake {

// Not thread-safe. Must be called under a lock.
Relation OpenRelation(Oid relationId);

// Not thread-safe. Must be called under a lock.
void CloseRelation(Relation relation);

double EstimateRelSize(Relation rel);

// Adds the relation's columns, with their DuckDB types, to `info`.
void SetTableInfo(duckdb::CreateTableInfo &info, Relation rel);

} // namespace pgducklake
