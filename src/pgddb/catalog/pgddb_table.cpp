#include "pgddb/catalog/pgddb_table.hpp"

#include "pgddb/logger.hpp"
#include "pgddb/pg/relations.hpp"
#include "pgddb/pgddb_process_lock.hpp"
#include "pgddb/pgddb_types.hpp" // ConvertPostgresToDuckColumnType

#include "pgddb/utility/cpp_only_file.hpp" // Must be last include.

namespace pgddb {

Relation
PostgresTable::OpenRelation(Oid relid) {
	std::lock_guard<std::recursive_mutex> lock(GlobalProcessLock::GetLock());
	return pgddb::OpenRelation(relid);
}

void
PostgresTable::SetTableInfo(duckdb::CreateTableInfo &info, Relation rel) {
	auto tupleDesc = pgddb::RelationGetDescr(rel);

	const auto n = pgddb::GetTupleDescNatts(tupleDesc);
	for (int i = 0; i < n; ++i) {
		Form_pg_attribute attr = pgddb::GetAttr(tupleDesc, i);
		if (pgddb::AttIsDropped(attr))
			continue;
		auto col_name = duckdb::string(pgddb::GetAttName(attr));
		auto duck_type = ConvertPostgresToDuckColumnType(attr);
		info.columns.AddColumn(duckdb::ColumnDefinition(duckdb::Identifier(col_name), duck_type));
		pd_log(DEBUG2, "(DuckDB/SetTableInfo) Column name: '%s', Type: %s", col_name.c_str(),
		       duck_type.ToString().c_str());
	}
}

} // namespace pgddb
