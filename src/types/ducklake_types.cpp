#include "pgducklake/types/ducklake_types.hpp"
#include "pgducklake/constants.hpp"
#include "pgducklake/planner/ddl_ruleutils.hpp"
#include "pgducklake/types/conversion.hpp"
#include "pgducklake/worker/duckdb_worker.hpp"

#include <string>
#include <vector>

#include <duckdb/common/sql_identifier.hpp>

extern "C" {
#include "postgres.h"

#include "catalog/namespace.h"
#include "catalog/pg_type.h"
#include "executor/tuptable.h"
#include "fmgr.h"
#include "nodes/parsenodes.h"
#include "nodes/primnodes.h"
#include "utils/builtins.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/syscache.h"

#include "pgducklake/planner/ruleutils.h"
}

#include "pgducklake/planner/subscript.h"
#include "pgducklake/pg/cpp_wrapper.hpp"

namespace pgducklake {

// Schema and type OIDs, looked up once and forgotten when a schema is dropped (DROP EXTENSION drops ours).
static struct {
	Oid ducklake_namespace;
	Oid row;
	Oid unresolved_type;
	Oid duckdb_struct;
	Oid variant;
	Oid pg_duckdb_row;
	Oid pg_duckdb_unresolved_type;
} cached_oids;

// Syscache hash of the `ducklake` schema this backend last resolved; outlives cached_oids.
static uint32 ducklake_namespace_hash = 0;

static void
#if PG_VERSION_NUM >= 190000
ResetCachedOids(Datum, SysCacheIdentifier, uint32 hashvalue) {
#else
ResetCachedOids(Datum, int, uint32 hashvalue) {
#endif
	// The extension may be gone: its next incarnation numbers snapshots and tables from the start again.
	if (hashvalue == 0 || hashvalue == ducklake_namespace_hash) {
		InvalidateWorkerCatalog();
	}
	cached_oids = {};
}

static Oid
LookupNamespace(const char *name, Oid *cache) {
	static bool callback_registered = false;
	if (!callback_registered) {
		CacheRegisterSyscacheCallback(NAMESPACEOID, ResetCachedOids, (Datum)0);
		callback_registered = true;
	}
	if (!OidIsValid(*cache))
		*cache = get_namespace_oid(name, /*missing_ok=*/true);
	return *cache;
}

static Oid
LookupType(Oid nsp, const char *type_name, Oid *cache) {
	if (!OidIsValid(*cache) && OidIsValid(nsp))
		*cache = GetSysCacheOid2(TYPENAMENSP, Anum_pg_type_oid, PointerGetDatum(type_name), ObjectIdGetDatum(nsp));
	return *cache;
}

// OID of the `ducklake` schema; InvalidOid before CREATE EXTENSION.
Oid
DucklakeNamespaceOid() {
	if (!OidIsValid(cached_oids.ducklake_namespace) &&
	    OidIsValid(LookupNamespace(PGDUCKLAKE_PG_SCHEMA, &cached_oids.ducklake_namespace))) {
		ducklake_namespace_hash = GetSysCacheHashValue1(NAMESPACEOID, ObjectIdGetDatum(cached_oids.ducklake_namespace));
	}
	return cached_oids.ducklake_namespace;
}

// pg_duckdb's `duckdb.row` / `duckdb.unresolved_type` (what its read_parquet() & co. return). Statements
// we plan ourselves, such as INSERT into a DuckLake table, can contain them; InvalidOid when pg_duckdb
// is not installed.
static Oid
LookupPgDuckdbType(const char *type_name, Oid *cache) {
	if (OidIsValid(*cache))
		return *cache;
	Oid nsp = InvalidOid;
	return LookupType(LookupNamespace("duckdb", &nsp), type_name, cache);
}

static Oid
PgDuckdbRowOid() {
	return LookupPgDuckdbType("row", &cached_oids.pg_duckdb_row);
}

static Oid
PgDuckdbUnresolvedTypeOid() {
	return LookupPgDuckdbType("unresolved_type", &cached_oids.pg_duckdb_unresolved_type);
}

// True for a row type whose `r['col']` we deparse as `r.col`: ours or pg_duckdb's.
static bool
IsRowType(Oid type_oid) {
	return OidIsValid(type_oid) && (type_oid == DuckdbRowOid() || type_oid == PgDuckdbRowOid());
}

Oid
DuckdbRowOid() {
	return LookupType(DucklakeNamespaceOid(), "row", &cached_oids.row);
}

Oid
UnresolvedTypeOid() {
	return LookupType(DucklakeNamespaceOid(), "unresolved_type", &cached_oids.unresolved_type);
}

Oid
DuckdbStructOid() {
	return LookupType(DucklakeNamespaceOid(), "struct", &cached_oids.duckdb_struct);
}

Oid
VariantOid() {
	return LookupType(DucklakeNamespaceOid(), "variant", &cached_oids.variant);
}

// ducklake.variant is a varlena text on the PG side. Mapping it to DuckDB's
// VARIANT logical type makes DuckLake store it as variant in its catalog;
// IMPORT FOREIGN SCHEMA queries duckdb_columns() data_type to recover the
// "variant" string (DuckDB's prepared-statement layer returns VARCHAR
// regardless).
bool
DucklakeTypeToDuckType(Oid pg_oid, duckdb::LogicalType &out) {
	if (OidIsValid(pg_oid) && pg_oid == VariantOid()) {
		out = duckdb::LogicalType::VARIANT();
		return true;
	}
	return false;
}

bool
DuckTypeToDucklakeType(const duckdb::LogicalType &type, Oid &out) {
	switch (type.id()) {
	case duckdb::LogicalTypeId::STRUCT:
	case duckdb::LogicalTypeId::UNION:
	case duckdb::LogicalTypeId::MAP: {
		Oid struct_oid = DuckdbStructOid();
		if (OidIsValid(struct_oid)) {
			out = struct_oid;
			return true;
		}
		return false;
	}
	case duckdb::LogicalTypeId::VARIANT: {
		Oid variant_oid = VariantOid();
		if (OidIsValid(variant_oid)) {
			out = variant_oid;
			return true;
		}
		return false;
	}
	default:
		return false;
	}
}

bool
ConvertDuckToDucklakeValue(Oid pg_oid, duckdb::Value &value, TupleTableSlot *slot, uint64_t col) {
	if (OidIsValid(pg_oid) && (pg_oid == DuckdbStructOid() || pg_oid == VariantOid())) {
		slot->tts_values[col] = pgducklake::ConvertToStringDatum(value);
		return true;
	}
	return false;
}

} // namespace pgducklake

// The DuckLake parts of the deparser surface in planner/ruleutils.h.

bool
pgducklake_is_fake_type(Oid type_oid) {
	return OidIsValid(type_oid) &&
	       (type_oid == pgducklake::DuckdbRowOid() || type_oid == pgducklake::UnresolvedTypeOid() ||
	        type_oid == pgducklake::DuckdbStructOid() || type_oid == pgducklake::VariantOid() ||
	        type_oid == pgducklake::PgDuckdbRowOid() || type_oid == pgducklake::PgDuckdbUnresolvedTypeOid());
}

// Returning -1 suppresses the "::ducklake.variant" cast get_const_expr would
// otherwise emit on variant literals, which DuckDB can't resolve.
int
pgducklake_show_type(Const *constval, int original_showtype) {
	if (constval && pgducklake_is_fake_type(constval->consttype))
		return -1;
	/* DuckDB has no unknown type; untyped constants keep it in the SELECT of an INSERT ... SELECT. */
	if (constval && constval->consttype == UNKNOWNOID)
		return -1;
	return original_showtype;
}

bool
pgducklake_var_is_duckdb_row(Var *var) {
	return var && pgducklake::IsRowType(var->vartype);
}

bool
pgducklake_func_returns_duckdb_row(RangeTblFunction *rtfunc) {
	if (rtfunc && rtfunc->funcexpr && IsA(rtfunc->funcexpr, FuncExpr)) {
		FuncExpr *fexpr = castNode(FuncExpr, rtfunc->funcexpr);
		if (pgducklake::IsRowType(fexpr->funcresulttype))
			return true;
	}
	return false;
}

// Deparse `r['col']` on a duckdb_row Var as `r.col` for DuckDB, where r is a
// FROM-clause function alias expanding to real columns. Strips the first index
// (trailing nested subscripts still print as `[...]`); returns sbsref unchanged otherwise.
SubscriptingRef *
pgducklake_strip_first_subscript(SubscriptingRef *sbsref, StringInfo buf) {
	if (!sbsref || !IsA(sbsref->refexpr, Var)) {
		return sbsref;
	}
	Var *var = (Var *)sbsref->refexpr;
	if (!pgducklake::IsRowType(var->vartype)) {
		return sbsref;
	}
	if (sbsref->refupperindexpr == NIL) {
		return sbsref;
	}
	Const *first = castNode(Const, linitial(sbsref->refupperindexpr));
	Oid typoutput;
	bool typIsVarlena;
	getTypeOutputInfo(first->consttype, &typoutput, &typIsVarlena);
	char *colname = OidOutputFunctionCall(typoutput, first->constvalue);
	appendStringInfo(buf, ".%s", quote_identifier(colname));

	SubscriptingRef *shorter = (SubscriptingRef *)copyObjectImpl(sbsref);
	shorter->refupperindexpr = list_delete_first(shorter->refupperindexpr);
	if (shorter->reflowerindexpr) {
		shorter->reflowerindexpr = list_delete_first(shorter->reflowerindexpr);
	}
	return shorter;
}

namespace pgducklake {

// Render a CALL argument Datum as a DuckDB SQL literal. Numeric types print
// bare; everything else is single-quoted as a DuckDB string literal.
static std::string
DatumToSqlLiteral(Datum value, Oid type_oid, bool isnull) {
	if (isnull)
		return "NULL";

	Oid typoutput;
	bool typisvarlena;
	getTypeOutputInfo(type_oid, &typoutput, &typisvarlena);
	char *val_str = OidOutputFunctionCall(typoutput, value);

	std::string result;
	switch (type_oid) {
	case BOOLOID:
	case INT2OID:
	case INT4OID:
	case INT8OID:
	case FLOAT4OID:
	case FLOAT8OID:
	case NUMERICOID:
		result = val_str;
		break;
	default:
		result = duckdb::SQLString::ToString(val_str);
		break;
	}

	pfree(val_str);
	return result;
}

// Deparse a CALL of a ducklake-only procedure into the DuckDB statement
// "CALL pgducklake.<proc>(args, named => ...)".
std::string
GetCallDef(CallStmt *call) {
	FuncExpr *funcexpr = call->funcexpr;

	char *proc_name = get_func_name(funcexpr->funcid);
	if (!proc_name)
		elog(ERROR, "could not find procedure with OID %u", funcexpr->funcid);

	std::vector<std::string> positional_args;
	std::string named_params;
	ListCell *lc;

	foreach (lc, funcexpr->args) {
		Node *arg = (Node *)lfirst(lc);

		if (!IsA(arg, Const))
			ereport(ERROR,
			        (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("non-constant arguments are not supported in "
			                                                        "DuckDB-routed procedures")));

		Const *c = (Const *)arg;

		if (c->consttype == REGCLASSOID && !c->constisnull) {
			Oid relid = DatumGetObjectId(c->constvalue);
			char *table_name = get_rel_name(relid);
			if (!table_name)
				elog(ERROR, "could not find relation with OID %u", relid);
			char *schema_name = get_namespace_name(get_rel_namespace(relid));
			if (!schema_name)
				elog(ERROR, "could not find namespace for relation with OID %u", relid);

			named_params += ", table_name => " + duckdb::SQLString::ToString(table_name);
			named_params += ", schema => " + duckdb::SQLString::ToString(schema_name);
		} else if (c->consttype == REGNAMESPACEOID && !c->constisnull) {
			Oid nspid = DatumGetObjectId(c->constvalue);
			char *schema_name = get_namespace_name(nspid);
			if (!schema_name)
				elog(ERROR, "could not find namespace with OID %u", nspid);

			named_params += ", schema => " + duckdb::SQLString::ToString(schema_name);
		} else {
			positional_args.push_back(DatumToSqlLiteral(c->constvalue, c->consttype, c->constisnull));
		}
	}

	std::string args_joined;
	for (size_t i = 0; i < positional_args.size(); i++) {
		if (i > 0)
			args_joined += ", ";
		args_joined += positional_args[i];
	}

	return "CALL " PGDUCKLAKE_DUCKDB_CATALOG "." + duckdb::SQLIdentifier::ToString(proc_name) + "(" + args_joined +
	       named_params + ")";
}

} // namespace pgducklake

extern "C" {

DECLARE_PG_FUNCTION(ducklake_row_in) {
	elog(ERROR, "Creating the ducklake.row type is not supported");
}

DECLARE_PG_FUNCTION(ducklake_row_out) {
	elog(ERROR, "Converting a ducklake.row to a string is not supported");
}

DECLARE_PG_FUNCTION(ducklake_row_subscript) {
	PG_RETURN_POINTER(&pgducklake::pg::duckdb_row_subscript_routines);
}

DECLARE_PG_FUNCTION(ducklake_unresolved_type_in) {
	return textin(fcinfo);
}

DECLARE_PG_FUNCTION(ducklake_unresolved_type_out) {
	return textout(fcinfo);
}

DECLARE_PG_FUNCTION(ducklake_unresolved_type_subscript) {
	PG_RETURN_POINTER(&pgducklake::pg::duckdb_unresolved_type_subscript_routines);
}

DECLARE_PG_FUNCTION(ducklake_unresolved_type_operator) {
	elog(ERROR, "ducklake.unresolved_type values can only be used in DuckDB execution");
}

DECLARE_PG_FUNCTION(ducklake_struct_in) {
	elog(ERROR, "Creating the ducklake.struct type is not supported");
}

DECLARE_PG_FUNCTION(ducklake_struct_out) {
	return textout(fcinfo);
}

DECLARE_PG_FUNCTION(ducklake_struct_subscript) {
	PG_RETURN_POINTER(&pgducklake::pg::duckdb_struct_subscript_routines);
}

DECLARE_PG_FUNCTION(ducklake_variant_in) {
	return DirectFunctionCall1(textin, PG_GETARG_DATUM(0));
}

DECLARE_PG_FUNCTION(ducklake_variant_out) {
	return DirectFunctionCall1(textout, PG_GETARG_DATUM(0));
}
}
