#include "pgducklake/worker/postgres_table.hpp"

#include "pgducklake/pg/logger.hpp"
#include "pgducklake/pg/relations.hpp"
#include "pgducklake/pg/process_lock.hpp"
#include "pgducklake/types/conversion.hpp" // ConvertPostgresToDuckColumnType

#include "pgducklake/pg/cpp_only_file.hpp" // Must be last include.

namespace pgducklake {

Relation
PostgresTable::OpenRelation(Oid relid) {
	std::lock_guard<std::recursive_mutex> lock(GlobalProcessLock::GetLock());
	return pgducklake::OpenRelation(relid);
}

void
PostgresTable::SetTableInfo(duckdb::CreateTableInfo &info, Relation rel) {
	auto tupleDesc = pgducklake::RelationGetDescr(rel);

	const auto n = pgducklake::GetTupleDescNatts(tupleDesc);
	for (int i = 0; i < n; ++i) {
		Form_pg_attribute attr = pgducklake::GetAttr(tupleDesc, i);
		if (pgducklake::AttIsDropped(attr))
			continue;
		auto col_name = duckdb::string(pgducklake::GetAttName(attr));
		auto duck_type = ConvertPostgresToDuckColumnType(attr);
		info.columns.AddColumn(duckdb::ColumnDefinition(duckdb::Identifier(col_name), duck_type));
		pd_log(DEBUG2, "(DuckDB/SetTableInfo) Column name: '%s', Type: %s", col_name.c_str(),
		       duck_type.ToString().c_str());
	}
}

} // namespace pgducklake
