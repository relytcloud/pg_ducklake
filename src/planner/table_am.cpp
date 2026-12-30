#include "pgducklake/planner/table_am.hpp"

extern "C" {
#include "postgres.h"

#include "utils/rel.h"
}

namespace pgducklake {

table_am_get_name_hook_t table_am_get_name_hook = nullptr;

const char *
TableAmGetName(const TableAmRoutine *am) {
	return table_am_get_name_hook ? table_am_get_name_hook(am) : nullptr;
}

const char *
TableAmGetName(Oid relid) {
	if (relid == InvalidOid) {
		return nullptr;
	}
	auto rel = RelationIdGetRelation(relid);
	const char *name = TableAmGetName(rel->rd_tableam);
	RelationClose(rel);
	return name;
}

} // namespace pgducklake
