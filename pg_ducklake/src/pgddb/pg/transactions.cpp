#include "pgddb/pgddb_utils.hpp"

extern "C" {
#include "postgres.h"
#include "access/xact.h" // RegisterXactCallback, XactEvent, SubXactEvent, SubTransactionId
#include "access/xlog.h" // XactLastRecEnd
}

#include "pgddb/pg/transactions.hpp"

namespace pgddb::pg {

bool
IsInTransactionBlock(bool is_top_level) {
	return PostgresFunctionGuard(::IsInTransactionBlock, is_top_level);
}

void
PreventInTransactionBlock(bool is_top_level, const char *statement_type) {
	return PostgresFunctionGuard(::PreventInTransactionBlock, is_top_level, statement_type);
}

void
RegisterXactCallback(XactCallback callback, void *arg) {
	return PostgresFunctionGuard(::RegisterXactCallback, callback, arg);
}

void
RegisterSubXactCallback(SubXactCallback callback, void *arg) {
	return PostgresFunctionGuard(::RegisterSubXactCallback, callback, arg);
}

} // namespace pgddb::pg
