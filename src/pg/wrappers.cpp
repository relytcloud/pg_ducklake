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
#include "access/xact.h" // RegisterXactCallback, XactEvent, SubXactEvent, SubTransactionId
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

#include "pgducklake/pg/transactions.hpp"

namespace pgducklake::pg {

const char *
GetConfigOption(const char *name, bool missing_ok, bool restrict_privileged) {
	return PostgresFunctionGuard(::GetConfigOption, name, missing_ok, restrict_privileged);
}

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

std::string
GetArgString(PG_FUNCTION_ARGS, int argno) {
	if (PG_NARGS() <= argno) {
		throw duckdb::InvalidInputException("argument %d is required", argno);
	}

	if (PG_ARGISNULL(argno)) {
		throw duckdb::InvalidInputException("argument %d cannot be NULL", argno);
	}

	return DatumToString(PG_GETARG_DATUM(argno));
}

namespace {
char *
DatumToCstring(Datum datum) {
	return text_to_cstring(DatumGetTextPP(datum));
}
} // namespace

std::string
DatumToString(Datum datum) {
	return std::string(PostgresFunctionGuard(DatumToCstring, datum));
}

void
ExplainPropertyText(const char *qlabel, const char *value, ExplainState *es) {
	PostgresFunctionGuard(::ExplainPropertyText, qlabel, value, es);
}

duckdb::ProfilerPrintFormat
DuckdbExplainFormat(ExplainState *es) {
	if (es->format == EXPLAIN_FORMAT_JSON)
		return duckdb::ProfilerPrintFormat::JSON();

	return duckdb::ProfilerPrintFormat::Default();
}

bool
IsExplainAnalyze(ExplainState *es) {
	return es->analyze;
}

} // namespace pgducklake::pg
