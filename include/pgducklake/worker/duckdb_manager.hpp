#pragma once

#include "duckdb.hpp"

#include <exception>
#include <string>

namespace pgducklake {

/* The engine of the shared duckdb worker and its base connection, which runs no backend's statement. Backends
 * have neither: they dispatch to the worker. */

// Worker main thread: the engine; the first call creates and configures it.
duckdb::DuckDB &WorkerDatabase();
// Worker main thread: the base connection, once the secrets of a changed SERVER or USER MAPPING are loaded again.
duckdb::Connection &WorkerConnection();
// Worker main thread: attach the worker's own "pgducklake" catalog.
void AttachWorkerDuckLake();
// Syscache invalidation, in any process: the next WorkerConnection() loads the secrets again.
void InvalidateWorkerSecrets();

/* Throws a duckdb exception on error (the DECLARE_PG_FUNCTION guard turns it into a PG error). */
duckdb::unique_ptr<duckdb::QueryResult> DuckDBQueryOrThrow(duckdb::ClientContext &context, const std::string &query);

/* Unwraps the JSON-serialized duckdb ErrorData in e.what() to the plain message. */
std::string DuckDBErrorMessage(const std::exception &e);

/* Inside ereport(): gives the error the SQLSTATE, detail and hint of the DuckDB exception. */
int DuckDBErrorFields(const std::exception &e);

} // namespace pgducklake
