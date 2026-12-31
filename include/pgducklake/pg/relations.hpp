#pragma once

#include "duckdb/parser/parsed_data/create_table_info.hpp"

#include "pgducklake/pg/declarations.hpp"

namespace pgducklake {

Relation OpenRelation(Oid relationId);

void CloseRelation(Relation relation);

double EstimateRelSize(Relation rel);

// Adds the relation's columns, with their DuckDB types, to `info`.
void SetTableInfo(duckdb::CreateTableInfo &info, Relation rel);

// One '1' or '0' per column SetTableInfo adds: whether Postgres compares its values by their bytes, like DuckDB does
// (the collation is "C" or the same as "C", or the type has no collations).
std::string ByteOrderedColumns(Relation rel);

} // namespace pgducklake
