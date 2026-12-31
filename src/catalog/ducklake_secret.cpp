/*
 * S3 / Azure / GCS secret management for pg_ducklake.
 *
 * Credentials live in the PostgreSQL catalog as a FOREIGN SERVER (public
 * options, e.g. endpoint/region) plus a USER MAPPING (secret options, hidden
 * from other roles by PG ACLs) on the dedicated "ducklake_secret" FDW. Before
 * a session, the shared worker drops and re-emits matching DuckDB
 * CREATE SECRET statements when they changed. This mirrors pg_duckdb's secret model, kept separate
 * from the unrelated "ducklake_fdw" (which attaches DuckLake databases).
 */

#include "pgducklake/catalog/ducklake_secret.hpp"
#include "pgducklake/pg/wrappers.hpp"
#include "pgducklake/worker/duckdb_manager.hpp"
#include "pgducklake/worker/duckdb_worker.hpp"

#include <initializer_list>
#include <string>

#include "duckdb.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/secret/secret_manager.hpp"

extern "C" {
#include "postgres.h"

#include "access/reloptions.h"
#include "access/xact.h"
#include "catalog/pg_foreign_data_wrapper.h"
#include "catalog/pg_foreign_server.h"
#include "catalog/pg_type.h"
#include "catalog/pg_user_mapping.h"
#include "commands/defrem.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "foreign/fdwapi.h"
#include "foreign/foreign.h"
#include "miscadmin.h"
#include "nodes/parsenodes.h"
#include "utils/builtins.h"
#include "utils/formatting.h"
#include "utils/inval.h"
#include "utils/syscache.h"

#include "pgducklake/vendor/pg_list.hpp"
}

#include "pgducklake/pg/cpp_wrapper.hpp"

namespace pgducklake {

static const char *const SECRET_FDW_NAME = "ducklake_secret";
static const char *const SECRET_PREFIX = "pgducklake_secret_";

namespace {

const char *
FindOption(List *options_list, const char *name) {
	foreach_node(DefElem, def, options_list) {
		if (strcmp(def->defname, name) == 0) {
			return defGetString(def);
		}
	}
	return nullptr;
}

/*
 * Modified version of Postgres' GetUserMapping: returns nullptr instead of
 * throwing when no mapping exists, and optionally fetches the options.
 */
UserMapping *
FindUserMapping(Oid userid, Oid serverid, bool with_options) {
	HeapTuple tp = SearchSysCache2(USERMAPPINGUSERSERVER, ObjectIdGetDatum(userid), ObjectIdGetDatum(serverid));
	if (!HeapTupleIsValid(tp)) {
		/* Not found for the specific user -- try PUBLIC */
		tp = SearchSysCache2(USERMAPPINGUSERSERVER, ObjectIdGetDatum(InvalidOid), ObjectIdGetDatum(serverid));
	}
	if (!HeapTupleIsValid(tp)) {
		return nullptr;
	}

	UserMapping *um = (UserMapping *)palloc(sizeof(UserMapping));
	um->umid = ((Form_pg_user_mapping)GETSTRUCT(tp))->oid;
	um->userid = userid;
	um->serverid = serverid;
	um->options = NIL;

	if (!with_options) {
		ReleaseSysCache(tp);
		return um;
	}

	bool isnull;
	Datum datum = SysCacheGetAttr(USERMAPPINGUSERSERVER, tp, Anum_pg_user_mapping_umoptions, &isnull);
	if (!isnull) {
		um->options = untransformRelOptions(datum);
	}
	ReleaseSysCache(tp);
	return um;
}

void
appendOptions(StringInfoData &buf, List *options) {
	foreach_node(DefElem, def, options) {
		const char *value = defGetString(def);
		// A quoted option name can hold any text.
		std::string name = duckdb::SQLIdentifier::ToString(def->defname);
		appendStringInfo(&buf, ", %s %s", name.c_str(), duckdb::SQLString::ToString(value).c_str());
	}
}

char *
MakeCreateSecretQuery(const char *server_name, const char *type, List *server_options,
                      List *mapping_options = nullptr) {
	StringInfoData buf;
	initStringInfo(&buf);
	// Quote the secret name as an identifier: server_name comes from the
	// catalog and may contain arbitrary characters from a quoted CREATE SERVER.
	char *secret_name = psprintf("%s%s", SECRET_PREFIX, server_name);
	appendStringInfo(&buf, "CREATE SECRET %s (", duckdb::SQLIdentifier::ToString(secret_name).c_str());
	appendStringInfo(&buf, "TYPE %s", duckdb::SQLIdentifier::ToString(type).c_str());
	appendOptions(buf, server_options);
	if (list_length(mapping_options) > 0) {
		appendOptions(buf, mapping_options);
	}
	appendStringInfoString(&buf, ")");
	return buf.data;
}

/*
 * Find a unique server name for a given prefix by appending an incrementing
 * suffix until an unused name is found.
 */
char *
FindServerName(const char *server_prefix) {
	if (get_foreign_server_oid(server_prefix, true) == InvalidOid) {
		return pstrdup(server_prefix);
	}
	for (uint32 i = 1;; i++) {
		char *server_name = psprintf("%s_%u", server_prefix, i);
		if (get_foreign_server_oid(server_name, true) == InvalidOid) {
			return server_name;
		}
		pfree(server_name);
	}
}

/*
 * Drop the helper-created servers (prefix or prefix_N) with the same type and
 * scope, which DuckDB cannot tell apart from the new secret, and return the
 * name to create it under. An empty scope means none. Must run inside SPI.
 */
char *
ReplaceServerName(const char *server_prefix, const char *type, const char *scope) {
	bool has_scope = scope[0] != '\0';
	Oid argtypes[3] = {TEXTOID, TEXTOID, TEXTOID};
	Datum values[3] = {CStringGetTextDatum(server_prefix), CStringGetTextDatum(type),
	                   has_scope ? CStringGetTextDatum(scope) : (Datum)0};
	char nulls[3] = {' ', ' ', has_scope ? ' ' : 'n'};
	auto ret = SPI_execute_with_args(R"(
SELECT s.srvname
FROM pg_catalog.pg_foreign_server s
JOIN pg_catalog.pg_foreign_data_wrapper w ON w.oid = s.srvfdw
WHERE w.fdwname = 'ducklake_secret'
  AND lower(s.srvtype) = lower($2)
  AND (s.srvname = $1 OR s.srvname ~ ('^' || $1 || '_[0-9]+$'))
  AND (SELECT option_value FROM pg_catalog.pg_options_to_table(s.srvoptions)
       WHERE option_name = 'scope') IS NOT DISTINCT FROM $3
ORDER BY length(s.srvname), s.srvname)",
	                                 3, argtypes, values, nulls, true, 0);
	if (ret != SPI_OK_SELECT) {
		elog(ERROR, "Could not look up existing '%s' secrets: %s", type, SPI_result_code_string(ret));
	}

	// DROP SERVER replaces SPI_tuptable; these rows stay valid until SPI_finish.
	SPITupleTable *servers = SPI_tuptable;
	uint64 nservers = SPI_processed;
	char *first_name = nullptr;
	for (uint64 i = 0; i < nservers; i++) {
		char *name = SPI_getvalue(servers->vals[i], servers->tupdesc, 1);
		if (i == 0) {
			first_name = name;
		}
		ret = SPI_exec(psprintf("DROP SERVER %s CASCADE", quote_identifier(name)), 0);
		if (ret != SPI_OK_UTILITY) {
			elog(ERROR, "Could not drop '%s' SERVER: %s", name, SPI_result_code_string(ret));
		}
	}
	return first_name ? first_name : FindServerName(server_prefix);
}

// A required text argument, palloc'd.
char *
ArgString(FunctionCallInfo fcinfo, int argno) {
	return pstrdup(pgducklake::pg::GetArgString(fcinfo, argno).c_str());
}

// The non-empty arguments from `start` on as the body of an OPTIONS clause; empty when there are none.
char *
ReadOptions(FunctionCallInfo fcinfo, int start, std::initializer_list<const char *> names) {
	StringInfoData buf;
	initStringInfo(&buf);
	int opt_idx = start;
	for (const char *name : names) {
		if (opt_idx >= PG_NARGS()) {
			break;
		}
		char *value = ArgString(fcinfo, opt_idx++);
		if (value[0] == '\0') {
			continue;
		}
		appendStringInfo(&buf, "%s%s %s", buf.len > 0 ? ", " : "", name, quote_literal_cstr(value));
	}
	return buf.data;
}

/*
 * Create the secret in the shared worker to validate it. Returns an error
 * string (palloc'd) or nullptr if the secret is valid. Also rejects
 * redact_keys placed on the SERVER instead of the USER MAPPING (they would be
 * world-readable). Outside a transaction block the worker rolls back the
 * transaction this opens when the statement ends; inside one the secret is
 * dropped again before the backend's worker transaction commits.
 */
const char *
GetQueryError(const char *query, List *server_options) {
	bool in_block = WorkerTransactionOpen() || IsInTransactionBlock(true);
	List *redacted_keys = NIL;
	try {
		auto result = QueryInWorker(duckdb::StringUtil::Format(
		    "%s%s; SELECT secret_string FROM duckdb_secrets() WHERE name = 'pgducklake_secret_validation'",
		    in_block ? "" : "BEGIN; ", query));
		for (auto &row : *result) {
			for (auto &entry : duckdb::StringUtil::Split(row.GetValue<std::string>(0), ';')) {
				auto separator = entry.find('=');
				if (separator != std::string::npos && entry.substr(separator + 1) == "redacted") {
					redacted_keys = lappend(redacted_keys, pstrdup(entry.substr(0, separator).c_str()));
				}
			}
		}
		if (in_block) {
			QueryInWorker("DROP SECRET pgducklake_secret_validation");
		}
	} catch (const std::exception &e) {
		return pstrdup(duckdb::ErrorData(e.what()).RawMessage().c_str());
	}

	StringInfoData restricted;
	initStringInfo(&restricted);
	int count = 0;
	ListCell *lc;
	foreach (lc, redacted_keys) {
		const char *key = (const char *)lfirst(lc);
		if (FindOption(server_options, key) != nullptr) {
			appendStringInfo(&restricted, "%s'%s'", count++ ? ", " : "", key);
		}
	}
	if (count == 0) {
		return nullptr;
	}
	return psprintf("%s %s cannot be used in the SERVER's OPTIONS, please move it to the USER MAPPING",
	                count == 1 ? "Option" : "Options", restricted.data);
}

// Set by the ProcessUtility hook so the FDW validator (which only receives
// options) can reach the target server's TYPE / oid.
const char *CurrentSecretServerType = nullptr;
Oid CurrentSecretServerOid = InvalidOid;

bool
IsSecretFdwServer(const char *servername) {
	ForeignServer *server = GetForeignServerByName(servername, true);
	if (!server) {
		return false;
	}
	Oid fdw_oid = get_foreign_data_wrapper_oid(SECRET_FDW_NAME, true);
	return fdw_oid != InvalidOid && server->fdwid == fdw_oid;
}

void
#if PG_VERSION_NUM >= 190000
InvalidateSecretsCallback(Datum, SysCacheIdentifier, uint32) {
#else
InvalidateSecretsCallback(Datum, int, uint32) {
#endif
	InvokeCPPFunc(pgducklake::InvalidateWorkerSecrets);
}

} // namespace

List *
ListCreateSecretQueries() {
	MemoryContext entry_ctx = CurrentMemoryContext;
	SPI_connect();

	auto query = R"(
		SELECT fs.oid AS server_oid
		FROM pg_foreign_server fs
		INNER JOIN pg_foreign_data_wrapper fdw ON fdw.oid = fs.srvfdw
		WHERE fdw.fdwname = 'ducklake_secret';
	)";

	auto ret = SPI_exec(query, 0);
	if (ret != SPI_OK_SELECT) {
		elog(ERROR, "Can't list DuckLake secrets: %s", SPI_result_code_string(ret));
	}

	List *results = NIL;
	for (uint64_t i = 0; i < SPI_processed; ++i) {
		HeapTuple tuple = SPI_tuptable->vals[i];
		bool is_null = false;
		Datum server_oid_datum = SPI_getbinval(tuple, SPI_tuptable->tupdesc, 1, &is_null);
		if (is_null) {
			elog(ERROR, "Expected server oid to be returned, but found NULL");
		}

		const Oid server_oid = DatumGetObjectId(server_oid_datum);
		auto user_mapping = FindUserMapping(GetUserId(), server_oid, true);
		List *user_mapping_options = user_mapping ? user_mapping->options : NIL;

		auto server = GetForeignServer(server_oid);

		// Build under the pre-SPI context so the result survives SPI_finish.
		MemoryContext spi_mem_ctx = MemoryContextSwitchTo(entry_ctx);
		auto secret_query =
		    MakeCreateSecretQuery(server->servername, server->servertype, server->options, user_mapping_options);
		results = lappend(results, secret_query);
		MemoryContextSwitchTo(spi_mem_ctx);
	}

	SPI_finish();
	return results;
}

void
ValidateSecret(const char *type, List *server_options, List *mapping_options) {
	if (type == nullptr) {
		elog(ERROR, "Missing required option: 'type'");
	}
	auto query = MakeCreateSecretQuery("validation", type, server_options, mapping_options);
	auto err = InvokeCPPFunc(GetQueryError, query, server_options);
	if (err != nullptr) {
		elog(ERROR, "%s", err);
	}
}

void
CaptureSecretServer(Node *parsetree) {
	CurrentSecretServerType = nullptr;
	CurrentSecretServerOid = InvalidOid;
	if (!parsetree) {
		return;
	}

	if (IsA(parsetree, CreateForeignServerStmt)) {
		// The server does not exist yet; read TYPE straight from the statement.
		auto *stmt = castNode(CreateForeignServerStmt, parsetree);
		if (strcmp(stmt->fdwname, SECRET_FDW_NAME) != 0 || stmt->servertype == nullptr) {
			return;
		}
		CurrentSecretServerType = pstrdup(stmt->servertype);
	} else if (IsA(parsetree, AlterForeignServerStmt)) {
		auto *stmt = castNode(AlterForeignServerStmt, parsetree);
		if (!IsSecretFdwServer(stmt->servername)) {
			return;
		}
		ForeignServer *server = GetForeignServerByName(stmt->servername, false);
		if (server->servertype != nullptr) {
			CurrentSecretServerType = pstrdup(server->servertype);
		}
	} else if (IsA(parsetree, CreateUserMappingStmt)) {
		auto *stmt = castNode(CreateUserMappingStmt, parsetree);
		if (!IsSecretFdwServer(stmt->servername)) {
			return;
		}
		CurrentSecretServerOid = GetForeignServerByName(stmt->servername, false)->serverid;
	} else if (IsA(parsetree, AlterUserMappingStmt)) {
		auto *stmt = castNode(AlterUserMappingStmt, parsetree);
		if (!IsSecretFdwServer(stmt->servername)) {
			return;
		}
		CurrentSecretServerOid = GetForeignServerByName(stmt->servername, false)->serverid;
	}
}

void
InitSecrets() {
	CacheRegisterSyscacheCallback(USERMAPPINGOID, InvalidateSecretsCallback, (Datum)0);
	CacheRegisterSyscacheCallback(FOREIGNSERVEROID, InvalidateSecretsCallback, (Datum)0);
}

} // namespace pgducklake

extern "C" {

DECLARE_PG_FUNCTION(ducklake_secret_fdw_handler) {
	// Secrets only; no foreign tables are created on this FDW.
	PG_RETURN_POINTER((void *)nullptr);
}

DECLARE_PG_FUNCTION(ducklake_secret_fdw_validator) {
	/* pg_upgrade restores options the old cluster validated; the utility hook that records the server is off. */
	if (IsBinaryUpgrade) {
		PG_RETURN_VOID();
	}

	Oid catalog = PG_GETARG_OID(1);
	List *options_list = untransformRelOptions(PG_GETARG_DATUM(0));

	if (catalog == ForeignDataWrapperRelationId) {
		foreach_node(DefElem, def, options_list) {
			elog(ERROR, "'ducklake_secret' FDW does not take any option, found '%s'", def->defname);
		}
		PG_RETURN_VOID();
	} else if (catalog == ForeignServerRelationId) {
		auto server_type = pgducklake::CurrentSecretServerType;
		pgducklake::CurrentSecretServerType = nullptr;
		pgducklake::ValidateSecret(server_type, options_list);
		PG_RETURN_VOID();
	} else if (catalog == UserMappingRelationId) {
		Oid server_oid = pgducklake::CurrentSecretServerOid;
		pgducklake::CurrentSecretServerOid = InvalidOid;
		if (server_oid == InvalidOid) {
			elog(ERROR, "USER MAPPING on the 'ducklake_secret' FDW could not resolve its server");
		}
		auto server = GetForeignServer(server_oid);
		pgducklake::ValidateSecret(server->servertype, server->options, options_list);
		PG_RETURN_VOID();
	}

	elog(ERROR, "'ducklake_secret' FDW only supports SERVER and USER MAPPING objects");
	PG_RETURN_VOID();
}

DECLARE_PG_FUNCTION(ducklake_create_s3_secret) {
	char *type = pgducklake::ArgString(fcinfo, 0);
	char *lc_type = asc_tolower(type, strlen(type));
	if (strcmp(lc_type, "r2") != 0 && strcmp(lc_type, "s3") != 0 && strcmp(lc_type, "gcs") != 0) {
		elog(ERROR,
		     "Invalid type '%s': this helper only supports 's3', 'gcs' or 'r2'. Use a raw CREATE SERVER / CREATE USER "
		     "MAPPING on the ducklake_secret FDW for advanced secrets.",
		     type);
	}

	char *key = pgducklake::ArgString(fcinfo, 1);
	char *secret = pgducklake::ArgString(fcinfo, 2);
	char *session_token = pgducklake::ArgString(fcinfo, 3);
	char *secret_name = psprintf("simple_%s_secret", lc_type);

	MemoryContext caller_context = CurrentMemoryContext;
	SPI_connect();
	const char *scope = PG_NARGS() > 8 ? pgducklake::ArgString(fcinfo, 8) : "";
	char *server_name = MemoryContextStrdup(caller_context, pgducklake::ReplaceServerName(secret_name, lc_type, scope));
	{
		StringInfoData create_server_query;
		initStringInfo(&create_server_query);
		appendStringInfo(&create_server_query, "CREATE SERVER %s TYPE %s FOREIGN DATA WRAPPER ducklake_secret",
		                 quote_identifier(server_name), quote_literal_cstr(type));
		char *options = pgducklake::ReadOptions(
		    fcinfo, 4, {"region", "url_style", "provider", "endpoint", "scope", "validation", "use_ssl"});
		if (options[0] != '\0') {
			appendStringInfo(&create_server_query, " OPTIONS (%s)", options);
		}
		auto ret = SPI_exec(create_server_query.data, 0);
		if (ret != SPI_OK_UTILITY) {
			elog(ERROR, "Could not create '%s' SERVER: %s", type, SPI_result_code_string(ret));
		}
	}
	{
		StringInfoData create_mapping_query;
		initStringInfo(&create_mapping_query);
		appendStringInfo(&create_mapping_query, "CREATE USER MAPPING FOR CURRENT_USER SERVER %s OPTIONS (KEY_ID %s",
		                 quote_identifier(server_name), quote_literal_cstr(key));
		appendStringInfo(&create_mapping_query, ", SECRET %s", quote_literal_cstr(secret));
		if (session_token[0] != '\0') {
			appendStringInfo(&create_mapping_query, ", session_token %s", quote_literal_cstr(session_token));
		}
		appendStringInfoString(&create_mapping_query, ");");
		auto ret = SPI_exec(create_mapping_query.data, 0);
		if (ret != SPI_OK_UTILITY) {
			elog(ERROR, "Could not create '%s' USER MAPPING: %s", type, SPI_result_code_string(ret));
		}
	}
	SPI_finish();

	PG_RETURN_TEXT_P(cstring_to_text(server_name));
}

DECLARE_PG_FUNCTION(ducklake_create_azure_secret) {
	char *connection_string = pgducklake::ArgString(fcinfo, 0);
	MemoryContext caller_context = CurrentMemoryContext;
	SPI_connect();
	const char *scope = PG_NARGS() > 1 ? pgducklake::ArgString(fcinfo, 1) : "";
	char *server_name =
	    MemoryContextStrdup(caller_context, pgducklake::ReplaceServerName("azure_secret", "azure", scope));
	{
		StringInfoData create_server_query;
		initStringInfo(&create_server_query);
		appendStringInfo(&create_server_query, "CREATE SERVER %s TYPE 'azure' FOREIGN DATA WRAPPER ducklake_secret",
		                 quote_identifier(server_name));
		char *options = pgducklake::ReadOptions(fcinfo, 1, {"scope"});
		if (options[0] != '\0') {
			appendStringInfo(&create_server_query, " OPTIONS (%s)", options);
		}
		auto ret = SPI_exec(create_server_query.data, 0);
		if (ret != SPI_OK_UTILITY) {
			elog(ERROR, "Could not create 'azure' SERVER: %s", SPI_result_code_string(ret));
		}
	}
	char *query = psprintf("CREATE USER MAPPING FOR CURRENT_USER SERVER %s OPTIONS (connection_string %s);",
	                       quote_identifier(server_name), quote_literal_cstr(connection_string));
	auto ret = SPI_exec(query, 0);
	if (ret != SPI_OK_UTILITY) {
		elog(ERROR, "Could not create 'azure' USER MAPPING: %s", SPI_result_code_string(ret));
	}
	SPI_finish();

	PG_RETURN_TEXT_P(cstring_to_text(server_name));
}

} // extern "C"
