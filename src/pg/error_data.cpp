#include "pgducklake/pg/error_data.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"

extern "C" {
#include "postgres.h"
}

namespace pgducklake::pg {

// DuckDB keeps exception extra info when it passes an error on, e.g. from a DuckDB thread to the query result.
static const char *const SQLSTATE_INFO_KEY = "pg_sqlstate";
static const char *const DETAIL_INFO_KEY = "pg_detail";
static const char *const HINT_INFO_KEY = "pg_hint";

void
ThrowAsDuckdbException(const char *source_name, ErrorData *error_data) {
	duckdb::unordered_map<duckdb::string, duckdb::string> extra_info;
	extra_info[SQLSTATE_INFO_KEY] = unpack_sql_state(error_data->sqlerrcode);
	if (error_data->detail) {
		extra_info[DETAIL_INFO_KEY] = error_data->detail;
	}
	if (error_data->hint) {
		extra_info[HINT_INFO_KEY] = error_data->hint;
	}
	auto message = duckdb::StringUtil::Format("(PGDuckDB/%s) %s", source_name, error_data->message);
	throw duckdb::Exception(extra_info, duckdb::ExceptionType::EXECUTOR, message);
}

void
ThrowWithSqlState(duckdb::ExceptionType type, const char *sqlstate, const std::string &message, const char *hint) {
	duckdb::unordered_map<duckdb::string, duckdb::string> extra_info;
	extra_info[SQLSTATE_INFO_KEY] = sqlstate;
	if (hint) {
		extra_info[HINT_INFO_KEY] = hint;
	}
	throw duckdb::Exception(extra_info, type, message);
}

void
ThrowPermissionDenied(const std::string &message) {
	ThrowWithSqlState(duckdb::ExceptionType::PERMISSION, "42501", message);
}

void
ThrowProtocolError(const std::string &message) {
	ThrowWithSqlState(duckdb::ExceptionType::IO, "XX000", message);
}

static const char *
CopyInfo(const duckdb::unordered_map<duckdb::string, duckdb::string> &extra_info, const char *key) {
	auto entry = extra_info.find(key);
	if (entry == extra_info.end()) {
		return nullptr;
	}
	return pstrdup(entry->second.c_str());
}

static std::string
Info(const duckdb::unordered_map<duckdb::string, duckdb::string> &extra_info, const char *key) {
	auto entry = extra_info.find(key);
	return entry == extra_info.end() ? "" : entry->second;
}

// The catalog entry kind DuckDB names in a missing or duplicate entry error.
static int
CatalogEntryErrcode(const std::string &kind, bool missing) {
	if (kind == "Table" || kind == "View") {
		return missing ? ERRCODE_UNDEFINED_TABLE : ERRCODE_DUPLICATE_TABLE;
	}
	if (kind == "Schema") {
		return missing ? ERRCODE_UNDEFINED_SCHEMA : ERRCODE_DUPLICATE_SCHEMA;
	}
	if (duckdb::StringUtil::Contains(kind, "Function") || kind == "Macro") {
		return missing ? ERRCODE_UNDEFINED_FUNCTION : ERRCODE_DUPLICATE_FUNCTION;
	}
	return missing ? ERRCODE_UNDEFINED_OBJECT : ERRCODE_DUPLICATE_OBJECT;
}

// 0 for the types that stay internal errors.
static int
ErrcodeOfType(const duckdb::ErrorData &error) {
	auto &extra_info = error.ExtraInfo();
	auto subtype = Info(extra_info, "error_subtype");
	switch (error.Type()) {
	case duckdb::ExceptionType::INTERRUPT:
		return ERRCODE_QUERY_CANCELED;
	case duckdb::ExceptionType::OUT_OF_MEMORY:
		return ERRCODE_OUT_OF_MEMORY;
	case duckdb::ExceptionType::TRANSACTION:
		return ERRCODE_T_R_SERIALIZATION_FAILURE;
	case duckdb::ExceptionType::NOT_IMPLEMENTED:
		return ERRCODE_FEATURE_NOT_SUPPORTED;
	case duckdb::ExceptionType::PERMISSION:
		return ERRCODE_INSUFFICIENT_PRIVILEGE;
	case duckdb::ExceptionType::IO:
	case duckdb::ExceptionType::HTTP:
		return ERRCODE_IO_ERROR;
	case duckdb::ExceptionType::PARSER:
	case duckdb::ExceptionType::SYNTAX:
		return ERRCODE_SYNTAX_ERROR;
	case duckdb::ExceptionType::CATALOG:
		if (subtype == "MISSING_ENTRY" || subtype == "ENTRY_ALREADY_EXISTS") {
			return CatalogEntryErrcode(Info(extra_info, "type"), subtype == "MISSING_ENTRY");
		}
		return ERRCODE_SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION;
	case duckdb::ExceptionType::BINDER:
		if (subtype == "COLUMN_NOT_FOUND") {
			return ERRCODE_UNDEFINED_COLUMN;
		}
		if (subtype == "NO_MATCHING_FUNCTION") {
			return ERRCODE_UNDEFINED_FUNCTION;
		}
		return ERRCODE_SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION;
	case duckdb::ExceptionType::MISMATCH_TYPE:
	case duckdb::ExceptionType::INVALID_TYPE:
		return ERRCODE_DATATYPE_MISMATCH;
	case duckdb::ExceptionType::PARAMETER_NOT_RESOLVED:
		return ERRCODE_INDETERMINATE_DATATYPE;
	case duckdb::ExceptionType::CONVERSION:
		return ERRCODE_DATA_EXCEPTION;
	case duckdb::ExceptionType::OUT_OF_RANGE:
		return ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE;
	case duckdb::ExceptionType::DIVIDE_BY_ZERO:
		return ERRCODE_DIVISION_BY_ZERO;
	case duckdb::ExceptionType::INVALID_INPUT:
		return ERRCODE_INVALID_PARAMETER_VALUE;
	case duckdb::ExceptionType::CONSTRAINT:
		return ERRCODE_INTEGRITY_CONSTRAINT_VIOLATION;
	case duckdb::ExceptionType::DEPENDENCY:
		return ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST;
	default:
		return 0;
	}
}

ErrorFields
GetErrorFields(const duckdb::ErrorData &error) {
	ErrorFields fields = {0, nullptr, nullptr};
	auto &extra_info = error.ExtraInfo();
	auto entry = extra_info.find(SQLSTATE_INFO_KEY);
	if (entry == extra_info.end() || entry->second.size() != 5) {
		fields.sqlerrcode = ErrcodeOfType(error);
		return fields;
	}
	auto &sqlstate = entry->second;
	fields.sqlerrcode = MAKE_SQLSTATE(sqlstate[0], sqlstate[1], sqlstate[2], sqlstate[3], sqlstate[4]);
	fields.detail = CopyInfo(extra_info, DETAIL_INFO_KEY);
	fields.hint = CopyInfo(extra_info, HINT_INFO_KEY);
	return fields;
}

ErrorFields
GetErrorFields(const std::exception &exception) {
	// DuckDB exceptions carry their ErrorData as JSON.
	const char *what = exception.what();
	if (what && what[0] == '{') {
		return GetErrorFields(duckdb::ErrorData(what));
	}
	return {0, nullptr, nullptr};
}

int
AddErrorFields(const ErrorFields &fields) {
	if (fields.sqlerrcode == 0) {
		return 0;
	}
	errcode(fields.sqlerrcode);
	if (fields.detail) {
		errdetail_internal("%s", fields.detail);
	}
	if (fields.hint) {
		// errhint_internal only exists since Postgres 18.
		errhint("%s", fields.hint);
	}
	return 0;
}

} // namespace pgducklake::pg
