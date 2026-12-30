#pragma once

namespace pgducklake::pg {

/*
 * Whether an interrupt is pending that Postgres turns into an error: backend termination, a query cancel (also
 * statement_timeout and lock_timeout), or transaction_timeout. The main thread reaches no CHECK_FOR_INTERRUPTS()
 * while it drives a DuckDB query, so that code polls this, stops the query, then raises the error (see
 * ThrowQueryInterrupt). A held-off cancel only counts with include_held_cancel, for callers that hold it themselves.
 */
bool QueryInterruptPending(bool include_held_cancel = false);

} // namespace pgducklake::pg
