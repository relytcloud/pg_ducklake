#pragma once

#include <string>

extern "C" {
struct ErrorData;
}

namespace duckdb {
class ErrorData;
}

namespace pgddb::pg {
// Fields of a Postgres error, besides its message, kept while it passes through DuckDB as an exception.
struct ErrorFields {
	// 0 if the error did not come from Postgres
	int sqlerrcode;
	// palloc'd, or nullptr
	const char *detail;
	const char *hint;
};

// Throws a Postgres error as a DuckDB exception that carries its SQLSTATE, detail and hint.
[[noreturn]] void ThrowAsDuckdbException(const char *source_name, ErrorData *error_data);

// Throws a DuckDB permission error that reaches the client with SQLSTATE 42501. Callable from DuckDB threads.
[[noreturn]] void ThrowPermissionDenied(const std::string &message);

// Fields of the Postgres error that ThrowAsDuckdbException created `error` from, in the current memory context.
ErrorFields GetErrorFields(const duckdb::ErrorData &error);

// Adds the fields to the Postgres error being reported (between errstart and errfinish). Returns 0 for ereport.
int AddErrorFields(const ErrorFields &fields);
} // namespace pgddb::pg
