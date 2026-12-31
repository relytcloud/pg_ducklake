#pragma once

#include <cstdint>
#include <exception>
#include <string>

extern "C" {
struct ErrorData;
}

namespace duckdb {
class ErrorData;
enum class ExceptionType : uint8_t;
} // namespace duckdb

namespace pgducklake::pg {
// Fields of a Postgres error, besides its message, kept while it passes through DuckDB as an exception.
struct ErrorFields {
	// 0 if the error has no SQLSTATE of its own (it is reported as an internal error)
	int sqlerrcode;
	// palloc'd, or nullptr
	const char *detail;
	const char *hint;
};

// Throws a Postgres error as a DuckDB exception that carries its SQLSTATE, detail and hint.
[[noreturn]] void ThrowAsDuckdbException(const char *source_name, ::ErrorData *error_data);

// Throws a DuckDB exception that reaches the client with this SQLSTATE and hint. Callable from DuckDB threads.
[[noreturn]] void ThrowWithSqlState(duckdb::ExceptionType type, const char *sqlstate, const std::string &message,
                                    const char *hint = nullptr);

// Throws a DuckDB permission error that reaches the client with SQLSTATE 42501. Callable from DuckDB threads.
[[noreturn]] void ThrowPermissionDenied(const std::string &message);

// A broken invariant between a backend and the worker: an IO error that keeps SQLSTATE XX000.
[[noreturn]] void ThrowProtocolError(const std::string &message);

// The SQLSTATE, detail and hint `error` was thrown with, or else the SQLSTATE of its DuckDB exception type.
// Allocates in the current memory context.
ErrorFields GetErrorFields(const duckdb::ErrorData &error);
ErrorFields GetErrorFields(const std::exception &exception);

// Adds the fields to the Postgres error being reported (between errstart and errfinish). Returns 0 for ereport.
int AddErrorFields(const ErrorFields &fields);
} // namespace pgducklake::pg
