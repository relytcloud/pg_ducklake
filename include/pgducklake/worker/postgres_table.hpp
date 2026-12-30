#pragma once

#include "duckdb/parser/parsed_data/create_table_info.hpp"

#include "pgducklake/pg/declarations.hpp"

#include "pgducklake/pg/cpp_only_file.hpp" // Must be last include.

namespace pgducklake {

// How DuckDB sees a PostgreSQL relation.
class PostgresTable {
public:
	static Relation OpenRelation(Oid relid);
	// Adds the relation's columns, with their DuckDB types, to `info`.
	static void SetTableInfo(duckdb::CreateTableInfo &info, Relation rel);
};

} // namespace pgducklake
