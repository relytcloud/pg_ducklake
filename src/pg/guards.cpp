#include "pgducklake/pg/guards.hpp"
#include "pgducklake/pg/wrappers.hpp"

#include <pthread.h>
#include <iomanip>
#include <sstream>

extern "C" {
#include "postgres.h"
#include "libpq/pqsignal.h"
}

namespace pgducklake {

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
	pg::ThrowWithSqlState(duckdb::ExceptionType::EXECUTOR, "57014", "Query cancelled");
}

ThreadSignalBlockGuard::ThreadSignalBlockGuard() : _saved_set() {
	sigset_t new_set;
	if (sigfillset(&new_set) < 0) {
		throw duckdb::InternalException("sigfillset() failed");
	}

	const int err = pthread_sigmask(SIG_BLOCK, &new_set, &_saved_set);
	if (err != 0) {
		throw duckdb::InternalException("pthread_sigmask(SIG_BLOCK) failed");
	}
}

ThreadSignalBlockGuard::~ThreadSignalBlockGuard() {
	// Restoring a mask pthread_sigmask() returned cannot fail.
	pthread_sigmask(SIG_SETMASK, &_saved_set, /*old_set*/ nullptr);
}

} // namespace pgducklake
