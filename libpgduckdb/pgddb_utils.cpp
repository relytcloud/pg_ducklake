#include "pgddb/pgddb_utils.hpp"

#include <iomanip>
#include <sstream>

#include "pgddb/pg/interrupts.hpp"
#include "pgddb/pgddb_duckdb.hpp"

#include "duckdb/parser/parser.hpp"

namespace pgddb {

void
ThrowQueryInterrupt(const char *name) {
	{
		// Callers may hold cancel interrupts off while DuckDB executes; the cancel has to be raised now.
		struct CancelInterruptsAllowedGuard {
			CancelInterruptsAllowedGuard() : query_cancel_holdoff_count(QueryCancelHoldoffCount) {
				QueryCancelHoldoffCount = 0;
			}
			~CancelInterruptsAllowedGuard() {
				QueryCancelHoldoffCount = query_cancel_holdoff_count;
			}
			uint32_t query_cancel_holdoff_count;
		} cancel_interrupts_allowed;
		__PostgresFunctionGuard__<decltype(&ProcessInterrupts), &ProcessInterrupts>(name);
	}
	// Postgres did not raise an error after all, but the query is stopped already.
	throw duckdb::Exception(duckdb::ExceptionType::EXECUTOR, "Query cancelled");
}

// Stops a statement that DuckDB still executes or that failed, and destroys its result.
static void
StopStatement(duckdb::ClientContext &context, duckdb::unique_ptr<duckdb::QueryResult> &res) {
	bool interrupted = res && InterruptIfOpen(context, *res);
	res.reset();
	// Only clear an interrupt raised here: the flag can be the abort signal of another query.
	if (interrupted) {
		context.ClearInterrupt();
	}
}

/*
 * Executes a statement and materializes its result. The main thread reaches no CHECK_FOR_INTERRUPTS() while
 * DuckDB executes, so poll for a cancel or termination in between the DuckDB tasks it runs.
 */
static duckdb::unique_ptr<duckdb::QueryResult>
ExecuteStatement(duckdb::ClientContext &context, duckdb::unique_ptr<duckdb::SQLStatement> statement) {
	duckdb::unique_ptr<duckdb::QueryResult> res;
	try {
		res = context.Submit(std::move(statement), duckdb::QueryParameters());
		if (!res->HasError()) {
			res->Materialize();
			while (!duckdb::IsTerminal(res->ExecuteTask())) {
				if (pg::QueryInterruptPending()) {
					StopStatement(context, res);
					ThrowQueryInterrupt("QueryOrThrow");
				}
			}
		}
	} catch (...) {
		StopStatement(context, res);
		throw;
	}
	if (res->HasError()) {
		res->ThrowError();
	}
	return res;
}

duckdb::unique_ptr<duckdb::QueryResult>
DuckDBManager::QueryOrThrow(duckdb::ClientContext &context, const std::string &query) {
	duckdb::Parser parser(context);
	try {
		parser.ParseQuery(query);
	} catch (std::exception &ex) {
		// Point to the location of the error in the query, like ClientContext::Query() does.
		duckdb::ErrorData error(ex);
		error.AddErrorLocation(query);
		error.Throw();
	}
	auto statements = std::move(parser.statements);
	if (statements.empty()) {
		auto res = context.Query(query, duckdb::QueryParameters());
		if (res->HasError()) {
			res->ThrowError();
		}
		return res;
	}

	duckdb::unique_ptr<duckdb::QueryResult> res;
	for (auto &statement : statements) {
		res = ExecuteStatement(context, std::move(statement));
	}
	return res;
}

void
AppendEscapedUri(std::ostringstream &oss, const char *str) {
	if (str == nullptr) {
		return;
	}

	while (*str) {
		char c = *str++;
		if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' ||
		    c == '.' || c == '~') {
			oss << c;
		} else {
			oss << '%' << std::setfill('0') << std::setw(2) << std::hex << std::uppercase
			    << static_cast<int>(static_cast<unsigned char>(c));
		}
	}
}

} // namespace pgddb
