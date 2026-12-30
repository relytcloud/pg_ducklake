#include "pgducklake/pg/wrappers.hpp"
#include "pgducklake/pg/guards.hpp"

#include "duckdb/common/exception.hpp"

extern "C" {
#include "postgres.h"
}

// Must be outside extern "C" (ICU templates) and after postgres.h (defines USE_ICU), before pg_locale.h.
#ifdef USE_ICU
#include <unicode/ucol.h>
#endif

extern "C" {
#include "access/xlog.h" // XactLastRecEnd
#include "fmgr.h"
#include "miscadmin.h"
#include "storage/proc.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/pg_locale.h"

#if PG_VERSION_NUM >= 180000
#include "commands/explain_format.h"
#include "commands/explain_state.h"
#else
#include "commands/explain.h"
#endif
}

namespace pgducklake::pg {

bool
IsCLocale(Oid collation_id) {
#if PG_VERSION_NUM >= 180000
	return pg_newlocale_from_collation(collation_id)->collate_is_c;
#else
	return lc_ctype_is_c(collation_id);
#endif
}

bool
QueryInterruptPending(bool include_held_cancel) {
	if (InterruptHoldoffCount != 0 || CritSectionCount != 0) {
		return false;
	}
	if (ProcDiePending) {
		return true;
	}
	if (QueryCancelPending && (include_held_cancel || QueryCancelHoldoffCount == 0)) {
		return true;
	}
#if PG_VERSION_NUM >= 170000
	if (TransactionTimeoutPending && TransactionTimeout > 0) {
		return true;
	}
#endif
	return false;
}

std::string
GetArgString(PG_FUNCTION_ARGS, int argno) {
	if (PG_NARGS() <= argno) {
		throw duckdb::InvalidInputException("argument %d is required", argno);
	}

	if (PG_ARGISNULL(argno)) {
		throw duckdb::InvalidInputException("argument %d cannot be NULL", argno);
	}

	return text_to_cstring(PG_GETARG_TEXT_PP(argno));
}

void
ExplainPropertyText(const char *qlabel, const char *value, ExplainState *es) {
	PostgresFunctionGuard(::ExplainPropertyText, qlabel, value, es);
}

} // namespace pgducklake::pg
