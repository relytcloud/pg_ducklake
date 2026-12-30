/*
 * create_options.cpp -- WITH (ducklake.*) clause stripping + application for
 * CREATE TABLE ... USING ducklake.
 */

#include "pgducklake/catalog/create_options.hpp"

#include <cstring>
#include <string>

#include <duckdb/parser/keyword_helper.hpp>

extern "C" {
#include "postgres.h"

#include "commands/defrem.h"
#include "nodes/parsenodes.h"
}

namespace pgducklake {

namespace {

PendingCreateOptions pending_create_options;

constexpr const char *kNamespace = "ducklake";
constexpr const char *kTablePath = "table_path";
constexpr const char *kVolatileBuffer = "volatile_buffer";

[[noreturn]] void
RejectUnknown(const char *name) {
	ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
	                errmsg("unrecognized ducklake create option \"ducklake.%s\"", name),
	                errhint("Supported options: ducklake.%s, ducklake.%s", kTablePath, kVolatileBuffer)));
}

bool
IsDucklakeNamespace(const DefElem *def) {
	return def->defnamespace != NULL && strcmp(def->defnamespace, kNamespace) == 0;
}

void
ParseTablePath(DefElem *def, PendingCreateOptions &out) {
	if (def->arg == NULL)
		ereport(ERROR,
		        (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("ducklake.%s requires a string value", kTablePath)));
	char *val = defGetString(def);
	if (val == NULL || val[0] == '\0')
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("ducklake.%s cannot be empty", kTablePath),
		                errhint("Omit the option to use the catalog default path.")));
	out.has_table_path = true;
	out.table_path = val;
}

} // namespace

bool
StripDucklakeCreateOptions(List **options_ref) {
	if (options_ref == NULL || *options_ref == NIL)
		return false;

	List *options = *options_ref;
	PendingCreateOptions parsed;

	ListCell *lc;
	foreach (lc, options) {
		DefElem *def = lfirst_node(DefElem, lc);
		if (!IsDucklakeNamespace(def))
			continue;

		if (strcmp(def->defname, kTablePath) == 0) {
			if (parsed.has_table_path)
				ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				                errmsg("ducklake.%s specified more than once", kTablePath)));
			ParseTablePath(def, parsed);
		} else if (strcmp(def->defname, kVolatileBuffer) == 0) {
			parsed.volatile_buffer = defGetBoolean(def);
		} else {
			RejectUnknown(def->defname);
		}

		options = foreach_delete_current(options, lc);
	}

	if (!parsed.has_table_path && !parsed.volatile_buffer) {
		*options_ref = options;
		return false;
	}

	parsed.present = true;
	pending_create_options = std::move(parsed);
	*options_ref = options;
	return true;
}

PendingCreateOptions
TakePendingCreateOptions() {
	PendingCreateOptions out = std::move(pending_create_options);
	pending_create_options = PendingCreateOptions {};
	return out;
}

void
ClearPendingCreateOptions() {
	pending_create_options = PendingCreateOptions {};
}

} // namespace pgducklake
