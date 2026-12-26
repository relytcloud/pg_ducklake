#pragma once

#include <type_traits>
#include <utility>

#include <duckdb/common/error_data.hpp>

#include "pgducklake/pg/error_data.hpp"

extern "C" {
#include "postgres.h"
}

namespace pgducklake {

template <typename Func, Func func, typename... FuncArgs>
typename std::invoke_result<Func, FuncArgs &&...>::type
__CPPFunctionGuard__(const char *func_name, const char *file_name, int line, FuncArgs &&...args) {
	const char *error_message = nullptr;
	pg::ErrorFields error_fields = {0, nullptr, nullptr};
	auto pg_es_start = PG_exception_stack;
	try {
		return func(std::forward<FuncArgs>(args)...);
	} catch (std::exception &ex) {
		const auto msg = ex.what();
		error_message = pstrdup(msg[0] == '{' ? duckdb::ErrorData(msg).Message().c_str() : msg);
		error_fields = pg::GetErrorFields(ex);
	}

	// A C++ exception escaping a PG_TRY without its PG_CATCH leaves PG_exception_stack
	// pointing at an unwound frame; elog(ERROR) below would then crash. Reset it as a
	// best effort (may leak resources the missed PG_CATCH should have freed). Fix the
	// cause by never throwing from inside a PG_TRY block -- wrap the throwing call in
	// InvokeCPPFunc so its own PG_CATCH runs.
	if (pg_es_start != PG_exception_stack) {
		elog(WARNING, "WARNING: Unexpected exception stack pointer. This is not expected, please report this.");
		PG_exception_stack = pg_es_start;
	}

	// Simplified version of `elog(ERROR, ...)`, with arguments inlined
	if (errstart_cold(ERROR, TEXTDOMAIN)) {
		pg::AddErrorFields(error_fields);
		errmsg_internal("(PGDuckDB/%s) %s", func_name, error_message);
		errfinish(file_name, line, func_name);
	}
	pg_unreachable();
}

} // namespace pgducklake

#define InvokeCPPFunc(FUNC, ...)                                                                                       \
	pgducklake::__CPPFunctionGuard__<decltype(&FUNC), &FUNC>(#FUNC, __FILE__, __LINE__, ##__VA_ARGS__)

#define DECLARE_PG_FUNCTION(func_name)                                                                                 \
	PG_FUNCTION_INFO_V1(func_name);                                                                                    \
	Datum func_name##_cpp(PG_FUNCTION_ARGS);                                                                           \
	Datum func_name(PG_FUNCTION_ARGS) {                                                                                \
		return InvokeCPPFunc(func_name##_cpp, fcinfo);                                                                 \
	}                                                                                                                  \
	Datum func_name##_cpp(PG_FUNCTION_ARGS __attribute__((unused)))
