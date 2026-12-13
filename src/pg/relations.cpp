#include "pgducklake/pg/relations.hpp"
#include "pgducklake/pg/guards.hpp"

#include "pgducklake/types/conversion.hpp" // ConvertPostgresToDuckColumnType

extern "C" {
#include "postgres.h"
#include "access/relation.h"   // relation_open and relation_close
#include "optimizer/plancat.h" // estimate_rel_size
#include "utils/pg_locale.h"
#include "utils/rel.h"
#include "utils/resowner.h"    // CurrentResourceOwner and TopTransactionResourceOwner
#include "executor/tuptable.h" // TupIsNull
}

namespace pgducklake {

#if PG_VERSION_NUM < 150000
// clang-format off

/*
 * Relation kinds with a table access method (rd_tableam).  Although sequences
 * use the heap table AM, they are enough of a special case in most uses that
 * they are not included here.  Likewise, partitioned tables can have an access
 * method defined so that their partitions can inherit it, but they do not set
 * rd_tableam; hence, this is handled specially outside of this macro.
 */
#define RELKIND_HAS_TABLE_AM(relkind) \
	((relkind) == RELKIND_RELATION || \
	 (relkind) == RELKIND_TOASTVALUE || \
	 (relkind) == RELKIND_MATVIEW)

// clang-format on
#endif

Relation
OpenRelation(Oid relationId) {
	// Open & close under TopTransactionResourceOwner: PG forbids opening with one resource owner and closing with
	// another, and it may switch owners between the two calls.
	ResourceOwner saveResourceOwner = CurrentResourceOwner;
	CurrentResourceOwner = TopTransactionResourceOwner;
	auto rel = PostgresFunctionGuard(relation_open, relationId, AccessShareLock);
	CurrentResourceOwner = saveResourceOwner;
	return rel;
}

void
CloseRelation(Relation rel) {
	// Open & close under TopTransactionResourceOwner: PG forbids opening with one resource owner and closing with
	// another, and it may switch owners between the two calls.
	ResourceOwner saveResourceOwner = CurrentResourceOwner;
	CurrentResourceOwner = TopTransactionResourceOwner;
	PostgresFunctionGuard(relation_close, rel, NoLock);

	CurrentResourceOwner = saveResourceOwner;
}

double
EstimateRelSize(Relation rel) {
	Cardinality cardinality = 0;

	if (RELKIND_HAS_TABLE_AM(rel->rd_rel->relkind) || rel->rd_rel->relkind == RELKIND_INDEX) {
		BlockNumber pages;
		double allvisfrac;
		PostgresFunctionGuard(estimate_rel_size, rel, nullptr, &pages, &cardinality, &allvisfrac);
	}

	return cardinality;
}

void
SetTableInfo(duckdb::CreateTableInfo &info, Relation rel) {
	TupleDesc tupdesc = RelationGetDescr(rel);
	for (int i = 0; i < tupdesc->natts; ++i) {
		Form_pg_attribute attr = TupleDescAttr(tupdesc, i);
		if (attr->attisdropped)
			continue;
		auto col_name = duckdb::string(NameStr(attr->attname));
		auto duck_type = ConvertPostgresToDuckColumnType(attr);
		info.columns.AddColumn(duckdb::ColumnDefinition(duckdb::Identifier(col_name), duck_type));
		pd_log(DEBUG2, "(DuckDB/SetTableInfo) Column name: '%s', Type: %s", col_name.c_str(),
		       duck_type.ToString().c_str());
	}
}

static bool
CollationIsByteOrdered(Oid collation_id) {
#if PG_VERSION_NUM >= 180000
	return pg_newlocale_from_collation(collation_id)->collate_is_c;
#else
	return lc_collate_is_c(collation_id);
#endif
}

std::string
ByteOrderedColumns(Relation rel) {
	std::string result;
	TupleDesc tupdesc = RelationGetDescr(rel);
	for (int i = 0; i < tupdesc->natts; ++i) {
		Form_pg_attribute attr = TupleDescAttr(tupdesc, i);
		if (attr->attisdropped)
			continue;
		bool byte_ordered =
		    !OidIsValid(attr->attcollation) || PostgresFunctionGuard(CollationIsByteOrdered, attr->attcollation);
		result += byte_ordered ? '1' : '0';
	}
	return result;
}

} // namespace pgducklake
