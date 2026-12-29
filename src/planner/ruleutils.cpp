#include "duckdb.hpp"
#include "duckdb/common/types/decimal.hpp"

#include "pgducklake/catalog/ducklake_fdw.hpp"
#include "pgducklake/catalog/ducklake_table.hpp"
#include "pgducklake/catalog/functions.hpp"
#include "pgducklake/constants.hpp"
#include "pgducklake/pg/wrappers.hpp"
#include "pgducklake/planner/ddl_ruleutils.hpp"
#include "pgducklake/planner/planner.hpp"
#include "pgducklake/types/conversion.hpp"
#include "pgducklake/types/ducklake_types.hpp"
#include "pgducklake/write/volatile_buffer.hpp"

#include <cfloat>

extern "C" {
#include "postgres.h"
#include "pgducklake/planner/ruleutils.h"

#include "access/relation.h"
#include "access/htup_details.h"
#include "catalog/heap.h"
#include "catalog/pg_class.h"
#include "catalog/pg_collation.h"
#include "catalog/pg_type.h"
#include "commands/tablecmds.h"
#include "datatype/timestamp.h"
#include "lib/stringinfo.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "nodes/parsenodes.h"
#include "parser/parse_coerce.h"
#include "parser/parse_collate.h"
#include "parser/parse_expr.h"
#include "parser/parse_node.h"
#include "parser/parse_relation.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/relcache.h"
#include "utils/syscache.h"

#include "pgducklake/vendor/pg_ruleutils.h"
#include "pgducklake/vendor/pg_list.hpp"
}

extern "C" {} // extern "C"

namespace pgducklake {

const char *deparse_catalog = PGDUCKLAKE_DUCKDB_CATALOG;

} // namespace pgducklake

extern "C" {

/* A ducklake-only function deparses as "system.main.<name>", where DuckDB finds its wrapper macro. */
char *
pgducklake_function_name(Oid funcid, bool *use_variadic_p) {
	if (!pgducklake::IsDucklakeOnlyFunction(funcid))
		return NULL;
	if (use_variadic_p)
		*use_variadic_p = false;
	char *func_name = get_func_name(funcid);
	// ducklake.query() is DuckDB's built-in query() table function.
	if (strcmp(func_name, "query") == 0)
		return pstrdup("query");
	return psprintf("system.main.%s", quote_identifier(func_name));
}

/* Raises integer_digits and scale to what the numeric_out text needs; false for NaN and the infinities. */
static bool
CountNumericDigits(const char *value, size_t *integer_digits, size_t *scale) {
	/* numeric_out emits finite values in plain decimal notation: [-]digits[.digits] */
	const char *digits = value + (*value == '-');
	size_t value_integer_digits = strspn(digits, "0123456789");
	if (value_integer_digits == 0) {
		return false;
	}

	const char *end = digits + value_integer_digits;
	size_t value_scale = 0;
	if (*end == '.') {
		++end;
		value_scale = strspn(end, "0123456789");
		end += value_scale;
	}
	if (*end != '\0') {
		return false;
	}

	*integer_digits = Max(*integer_digits, value_integer_digits);
	*scale = Max(*scale, value_scale);
	return true;
}

/*
 * The DuckDB type that keeps an unconstrained NUMERIC constant with this many digits. Follows DuckDB's own rule for a
 * decimal literal (the width counts every digit, including the leading zero of 0.0125, and more than 38 digits is a
 * DOUBLE), so a quoted constant gets the same type as a bare literal.
 */
static const char *
NumericTypeName(size_t integer_digits, size_t scale) {
	size_t width = integer_digits + scale;
	if (width > duckdb::Decimal::MAX_WIDTH_DECIMAL) {
		return "double";
	}
	return psprintf("decimal(%zu,%zu)", width, scale);
}

/* The DuckDB type for a cast of a value of this type to a NUMERIC without precision; NULL if it needs no cast. */
static const char *
BareNumericTypeName(Oid source_type) {
	switch (getBaseType(source_type)) {
	case NUMERICOID:
		return NULL;
	case INT2OID:
		return "decimal(5,0)";
	case INT4OID:
		return "decimal(10,0)";
	case INT8OID:
		return "decimal(19,0)";
	default:
		return "double";
	}
}

/*
 * A NUMERIC without precision keeps all digits in Postgres, but DuckDB reads it as DECIMAL(18,3). DuckDB has no type
 * that holds every NUMERIC, so the cast depends on the value: a numeric(p,s) gets none, an integer a DECIMAL that
 * holds the type, everything else a DOUBLE (like a NUMERIC column without precision). A real goes through its text:
 * 0.1::real is 0.1 as a NUMERIC, but 0.10000000149011612 as a DOUBLE.
 */
bool
pgducklake_append_numeric_cast(StringInfo buf, const Node *arg, Oid result_type, int32 result_typmod) {
	if (result_typmod >= 0 || (result_type != NUMERICOID && result_type != NUMERICARRAYOID)) {
		return false;
	}

	Oid source_type = getBaseType(exprType(arg));
	Oid source_element_type = get_element_type(source_type);
	if (OidIsValid(source_element_type)) {
		source_type = getBaseType(source_element_type);
	}

	const char *type_name = BareNumericTypeName(source_type);
	if (!type_name) {
		return true;
	}

	const char *array_suffix = result_type == NUMERICARRAYOID ? "[]" : "";
	if (source_type == FLOAT4OID) {
		appendStringInfo(buf, "::varchar%s", array_suffix);
	}
	appendStringInfo(buf, "::%s%s", type_name, array_suffix);
	return true;
}

static bool IsDoubleNumeric(const Node *node);

static bool
AnyDoubleNumeric(const List *nodes) {
	ListCell *lc;
	foreach (lc, nodes) {
		const Node *node = (const Node *)lfirst(lc);
		if (IsA(node, TargetEntry)) {
			node = (const Node *)((const TargetEntry *)node)->expr;
		}
		if (IsDoubleNumeric(node)) {
			return true;
		}
	}
	return false;
}

/* Whether DuckDB evaluates this NUMERIC expression as a DOUBLE, because of pgducklake_append_numeric_cast. */
static bool
IsDoubleNumeric(const Node *node) {
	if (!node || exprType(node) != NUMERICOID) {
		return false;
	}

	const Node *cast_arg = NULL;
	switch (nodeTag(node)) {
	case T_RelabelType:
		cast_arg = (const Node *)((const RelabelType *)node)->arg;
		break;
	case T_CoerceViaIO:
		cast_arg = (const Node *)((const CoerceViaIO *)node)->arg;
		break;
	case T_FuncExpr: {
		const FuncExpr *func = (const FuncExpr *)node;
		if (func->funcformat != COERCE_EXPLICIT_CAST || exprIsLengthCoercion(node, NULL)) {
			return false;
		}
		cast_arg = (const Node *)linitial(func->args);
		break;
	}
	case T_OpExpr: {
		const OpExpr *op = (const OpExpr *)node;
		switch (get_opcode(op->opno)) {
		case F_NUMERIC_ADD:
		case F_NUMERIC_SUB:
		case F_NUMERIC_MUL:
		case F_NUMERIC_DIV:
		case F_NUMERIC_MOD:
		case F_NUMERIC_UMINUS:
			return AnyDoubleNumeric(op->args);
		default:
			return false;
		}
	}
	case T_Aggref: {
		const Aggref *agg = (const Aggref *)node;
		switch (agg->aggfnoid) {
		case F_SUM_NUMERIC:
		case F_AVG_NUMERIC:
		case F_MIN_NUMERIC:
		case F_MAX_NUMERIC:
			return AnyDoubleNumeric(agg->args);
		default:
			return false;
		}
	}
	case T_CoalesceExpr:
		return AnyDoubleNumeric(((const CoalesceExpr *)node)->args);
	default:
		return false;
	}

	if (exprTypmod(node) >= 0) {
		return false;
	}
	if (exprType(cast_arg) == NUMERICOID) {
		return IsDoubleNumeric(cast_arg);
	}
	const char *type_name = BareNumericTypeName(exprType(cast_arg));
	return type_name && strcmp(type_name, "double") == 0;
}

/*
 * round(x::numeric, 2) is how a double precision is rounded to decimals in Postgres. Rounding the DOUBLE differs:
 * 0.015 is stored as slightly less, so DuckDB gives 0.01 where Postgres gives 0.02. So the value is converted to a
 * DECIMAL by its first 15 (DBL_DIG) digits, like Postgres does. For round() the DECIMAL has the requested scale, so
 * the conversion rounds, and only once; the other functions need more digits than they return.
 */
void
pgducklake_apply_numeric_rounding_arg(StringInfo buf, int arg_start, const FuncExpr *expr, int arg_index) {
	if (arg_index != 0) {
		return;
	}

	bool is_round = false;
	switch (expr->funcid) {
	case F_ROUND_NUMERIC:
	case F_ROUND_NUMERIC_INT4:
		is_round = true;
		break;
	case F_TRUNC_NUMERIC:
	case F_TRUNC_NUMERIC_INT4:
	case F_CEIL_NUMERIC:
	case F_CEILING_NUMERIC:
	case F_FLOOR_NUMERIC:
		break;
	default:
		return;
	}

	if (!IsDoubleNumeric((const Node *)linitial(expr->args))) {
		return;
	}

	int scale = DBL_DIG;
	if (list_length(expr->args) == 1) {
		scale = is_round ? 0 : DBL_DIG;
	} else if (IsA(lsecond(expr->args), Const) && !((const Const *)lsecond(expr->args))->constisnull) {
		int digits = DatumGetInt32(((const Const *)lsecond(expr->args))->constvalue);
		if (digits >= 0) {
			scale = Min(is_round ? digits : Max(digits, DBL_DIG), (int)duckdb::Decimal::MAX_WIDTH_DECIMAL);
		}
	}

	char *arg = pstrdup(buf->data + arg_start);
	buf->len = arg_start;
	buf->data[buf->len] = '\0';
	appendStringInfo(buf, "format('{:.%dg}', %s)::decimal(%d,%d)", DBL_DIG, arg,
	                 (int)duckdb::Decimal::MAX_WIDTH_DECIMAL, scale);
	pfree(arg);
}

/*
 * Postgres drops a cast to the type an expression already has while parsing, so length(x)::integer can't fix the
 * DuckDB type from SQL. Set-returning functions get no cast: a cast is a syntax error in the FROM clause.
 */
void
pgducklake_append_result_cast(StringInfo buf, const Node *expr) {
	if (IsA(expr, FuncExpr) && ((const FuncExpr *)expr)->funcretset) {
		return;
	}

	switch (exprType(expr)) {
	case INT2OID:
		appendStringInfoString(buf, "::smallint");
		break;
	case INT4OID:
		appendStringInfoString(buf, "::integer");
		break;
	default:
		break;
	}
}

/* Whether pgducklake_apply_length_coercion deparses this length coercion as another expression than the cast. */
static bool
IsRewrittenLengthCoercion(FuncExpr *expr, int32 typmod) {
	switch (expr->funcresulttype) {
	case VARCHAROID:
	case BPCHAROID:
		/* Only an explicit cast truncates; an assignment cast raises an error, which cannot be expressed. */
		return expr->funcformat == COERCE_EXPLICIT_CAST && typmod >= (int32)VARHDRSZ;
	case TIMESTAMPOID:
	case TIMESTAMPTZOID:
		return typmod >= 0 && typmod <= MAX_TIMESTAMP_PRECISION;
	default:
		return false;
	}
}

int32
pgducklake_length_coercion_cast_typmod(FuncExpr *expr, int32 typmod) {
	return IsRewrittenLengthCoercion(expr, typmod) ? -1 : typmod;
}

/*
 * DuckDB accepts a cast to varchar(n) or char(n) but ignores the length, where Postgres truncates the string to n
 * characters. It rounds a timestamp(p) to 0, 3 or 6 fractional digits only and accepts no precision for
 * timestamptz, where Postgres rounds to p digits. So the cast that was just deparsed at cast_start is replaced by
 * an expression that does the same:
 *
 * s::varchar(2)     ->  left((s)::character varying, 2)
 * s::char(2)        ->  rtrim(left((s)::bpchar, 2), ' ')
 * t::timestamp(2)   ->  (CASE WHEN isfinite(T) THEN make_timestamp(round(epoch_us(T) - E, -4) + E) ELSE T END)
 *                       where T is (t)::timestamp without time zone and E is 946684800000000
 * t::timestamptz(2) ->  the same with make_timestamptz
 *
 * A char(n) is stripped of its trailing spaces like the char(n) values DuckDB reads from a Postgres table; a result
 * column of that type is padded again when it gets back to Postgres.
 *
 * Postgres rounds a timestamp half away from its epoch 2000-01-01 (AdjustTimestampForTypmod), so that epoch (E, in
 * microseconds since 1970) is subtracted before round() and added back.
 */
void
pgducklake_apply_length_coercion(StringInfo buf, int cast_start, FuncExpr *expr, int32 typmod) {
	if (!IsRewrittenLengthCoercion(expr, typmod)) {
		return;
	}

	char *cast = pstrdup(buf->data + cast_start);
	buf->len = cast_start;
	buf->data[buf->len] = '\0';

	switch (expr->funcresulttype) {
	case VARCHAROID:
		appendStringInfo(buf, "left(%s, %d)", cast, typmod - (int32)VARHDRSZ);
		break;
	case BPCHAROID:
		appendStringInfo(buf, "rtrim(left(%s, %d), ' ')", cast, typmod - (int32)VARHDRSZ);
		break;
	case TIMESTAMPOID:
	case TIMESTAMPTZOID: {
		/* A timestamp has no more than microseconds. */
		if (typmod == MAX_TIMESTAMP_PRECISION) {
			appendStringInfoString(buf, cast);
			break;
		}

		const char *make_timestamp = expr->funcresulttype == TIMESTAMPOID ? "make_timestamp" : "make_timestamptz";
		int64 postgres_epoch = (int64)(POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) * USECS_PER_DAY;
		appendStringInfo(buf,
		                 "(CASE WHEN isfinite(%s) THEN %s(round(epoch_us(%s) - " INT64_FORMAT ", %d) + " INT64_FORMAT
		                 ") ELSE %s END)",
		                 cast, make_timestamp, cast, postgres_epoch, typmod - MAX_TIMESTAMP_PRECISION, postgres_epoch,
		                 cast);
		break;
	}
	default:
		break;
	}

	pfree(cast);
}

const char *
pgducklake_const_type_name(Const *constval, const char *extval) {
	// DuckDB reads plain "numeric" as DECIMAL(18,3), which rounds or overflows the constant.
	if (constval->consttype == NUMERICOID && constval->consttypmod < 0) {
		size_t integer_digits = 0;
		size_t scale = 0;
		if (CountNumericDigits(extval, &integer_digits, &scale)) {
			return NumericTypeName(integer_digits, scale);
		}
		// NaN and the infinities fit no DECIMAL.
		return "double";
	}
	return format_type_with_typemod(constval->consttype, constval->consttypmod);
}

/*
 * The type an array constant is cast to, without the extra dimensions only DuckDB has in its type names. All elements
 * of a DuckDB list have the same type, so for NUMERIC without typmod it has to fit every one of them.
 */
static const char *
ArrayConstTypeName(const Const *constval, Oid element_type, ArrayType *array) {
	if (element_type != NUMERICOID || constval->consttypmod >= 0) {
		return format_type_with_typemod(constval->consttype, constval->consttypmod);
	}

	size_t integer_digits = 0;
	size_t scale = 0;
	bool has_digits = false;
	bool is_decimal = true;

	ArrayIterator iterator = array_create_iterator(array, 0, NULL);
	Datum value;
	bool is_null;
	while (is_decimal && array_iterate(iterator, &value, &is_null)) {
		if (is_null) {
			continue;
		}
		has_digits = true;
		is_decimal = CountNumericDigits(OidOutputFunctionCall(F_NUMERIC_OUT, value), &integer_digits, &scale);
	}
	array_free_iterator(iterator);

	if (!has_digits) {
		return format_type_with_typemod(constval->consttype, constval->consttypmod);
	}
	// NaN and the infinities fit no DECIMAL.
	return psprintf("%s[]", is_decimal ? NumericTypeName(integer_digits, scale) : "double");
}

/* Postgres writes an array constant as '{1,2}'; DuckDB only reads list literals, [1, 2]. */
bool
pgducklake_append_array_const(Const *constval, StringInfo buf, int showtype) {
	if (!constval || constval->constisnull) {
		return false;
	}

	Oid element_type = get_element_type(getBaseType(constval->consttype));
	if (!OidIsValid(element_type)) {
		return false;
	}

	ArrayType *array = DatumGetArrayTypeP(constval->constvalue);
	int ndim = ARR_NDIM(array);
	appendStringInfoChar(buf, '[');

	if (ndim > 0) {
		int slice_ndim = ndim > 1 ? ndim - 1 : 0;
		int16 element_len;
		bool element_byval;
		char element_align;
		get_typlenbyvalalign(element_type, &element_len, &element_byval, &element_align);

		ArrayIterator iterator = array_create_iterator(array, slice_ndim, NULL);
		Datum value;
		bool is_null;
		bool first = true;
		while (array_iterate(iterator, &value, &is_null)) {
			if (!first) {
				appendStringInfoString(buf, ", ");
			}
			first = false;

			if (slice_ndim == 0) {
				Const *element = makeConst(element_type, constval->consttypmod, constval->constcollid, element_len,
				                           value, is_null, element_byval);
				appendStringInfoString(buf, pgducklake_deparse_expression((Node *)element, NIL, false, false));
			} else {
				/* A slice is part of the outer list literal: a cast would apply the outer element type to it. */
				Const *slice = makeConst(constval->consttype, constval->consttypmod, constval->constcollid,
				                         constval->constlen, value, is_null, constval->constbyval);
				pgducklake_append_array_const(slice, buf, -1);
			}
		}

		array_free_iterator(iterator);
	}

	appendStringInfoChar(buf, ']');
	if (showtype >= 0) {
		appendStringInfo(buf, "::%s", ArrayConstTypeName(constval, element_type, array));
		/* Postgres has one array type for every dimensionality; DuckDB needs a [] per nested list. */
		for (int dimension = 1; dimension < ndim; dimension++) {
			appendStringInfoString(buf, "[]");
		}
	}

	return true;
}

bool
pgducklake_deparse_const_literal(Const *constval, StringInfo buf) {
	if (constval->consttype != BYTEAOID) {
		return false;
	}
	/* PG renders bytea as one whole-string hex literal ('\x68656c6c6f'), but
	 * DuckDB's VARCHAR->BLOB cast decodes \xHH escapes per byte, so emit the
	 * per-byte form; the appended ::bytea label stays valid (BLOB alias). */
	bytea *vlena = DatumGetByteaPP(constval->constvalue);
	const unsigned char *vdata = (const unsigned char *)VARDATA_ANY(vlena);
	int vlen = VARSIZE_ANY_EXHDR(vlena);
	appendStringInfoChar(buf, '\'');
	for (int i = 0; i < vlen; i++) {
		appendStringInfo(buf, "\\x%02x", vdata[i]);
	}
	appendStringInfoChar(buf, '\'');
	return true;
}

// Emit `<ref>.*` at top level so DuckDB returns the underlying columns, else the
// bare alias.
char *
pgducklake_write_row_refname(StringInfo buf, char *refname, bool is_top_level) {
	appendStringInfoString(buf, quote_identifier(refname));
	if (is_top_level) {
		appendStringInfoString(buf, ".*");
		return NULL;
	}
	return refname;
}

/*
 * "db.schema" for a PG schema: the DuckLake catalog for a DuckLake table, else
 * the "pgduckdb" catalog name (DuckDB-internal, never user-visible), which the
 * worker resolves to a scan by the backend.
 */
static const char *
DbAndSchemaString(const char *postgres_schema_name, bool is_ducklake) {
	const char *db_name = is_ducklake ? pgducklake::deparse_catalog : "pgduckdb";
	return psprintf("%s.%s", quote_identifier(db_name), quote_identifier(postgres_schema_name));
}

/* Fully qualified DuckDB-side name "db.schema.table" for the PG relation. */
char *
pgducklake_relation_name(Oid relation_oid) {
	char *foreign_table_name = pgducklake::GetDucklakeForeignTableName(relation_oid);
	if (foreign_table_name)
		return foreign_table_name;

	HeapTuple tp = SearchSysCache1(RELOID, ObjectIdGetDatum(relation_oid));
	if (!HeapTupleIsValid(tp))
		elog(ERROR, "cache lookup failed for relation %u", relation_oid);
	Form_pg_class relation = (Form_pg_class)GETSTRUCT(tp);
	const char *relname = NameStr(relation->relname);
	const char *postgres_schema_name = get_namespace_name_or_temp(relation->relnamespace);
	const char *db_and_schema = DbAndSchemaString(postgres_schema_name, pgducklake::IsDucklakeRelation(relation_oid));

	char *result = psprintf("%s.%s", db_and_schema, quote_identifier(relname));

	ReleaseSysCache(tp);

	return result;
}

char *
pgducklake_query_relation_name(Oid relation_oid) {
	char *replaced = pgducklake::VolatileQueryRelation(relation_oid);
	return replaced ? replaced : pgducklake_relation_name(relation_oid);
}

/* A replaced relation is no longer addressable by its own name, so it needs an alias. */
static bool
AliasReplacedRelations(Node *node, void *context) {
	if (node == NULL)
		return false;

	if (IsA(node, Query)) {
		Query *query = (Query *)node;
		foreach_node(RangeTblEntry, rte, query->rtable) {
			if (rte->rtekind != RTE_RELATION || rte->alias != NULL)
				continue;
			if (pgducklake::VolatileQueryRelation(rte->relid))
				rte->alias = makeAlias(rte->eref->aliasname, NIL);
		}
#if PG_VERSION_NUM >= 160000
		return query_tree_walker(query, AliasReplacedRelations, context, 0);
#else
		return query_tree_walker(query, (bool (*)())((void *)AliasReplacedRelations), context, 0);
#endif
	}

#if PG_VERSION_NUM >= 160000
	return expression_tree_walker(node, AliasReplacedRelations, context);
#else
	return expression_tree_walker(node, (bool (*)())((void *)AliasReplacedRelations), context);
#endif
}

/* Forces ISO date format, the only one DuckDB understands. */
char *
pgducklake_get_querydef(Query *query) {
	AliasReplacedRelations((Node *)query, NULL);
	auto save_nestlevel = NewGUCNestLevel();
	SetConfigOption("DateStyle", "ISO, YMD", PGC_USERSET, PGC_S_SESSION);
	char *result = pgducklake_pg_get_querydef_internal(query, false);
	AtEOXact_GUC(false, save_nestlevel);
	return result;
}

/*
 * True for expressions that should be printed; false for the synthetic
 * "default" markers Postgres uses internally.
 */
bool
pgducklake_is_not_default_expr(Node *node, void *context) {
	if (node == NULL) {
		return false;
	}

	if (IsA(node, Var) || IsA(node, Param)) {
		return true;
	} else if (IsA(node, Const)) {
		/* If location is -1, it comes from the DEFAULT clause */
		Const *con = (Const *)node;
		if (con->location != -1) {
			return true;
		}
	}

#if PG_VERSION_NUM >= 160000
	return expression_tree_walker(node, pgducklake_is_not_default_expr, context);
#else
	return expression_tree_walker(node, (bool (*)())((void *)pgducklake_is_not_default_expr), context);
#endif
}

/*
 * Whether the columns produced by the source of an INSERT (a SELECT or a
 * multi-row VALUES) differ from the expressions assigned to the target
 * columns. DuckDB matches the two by position, but the rewriter sorts the
 * target list in table column order while the source keeps the user's order.
 */
bool
pgducklake_insert_source_needs_reorder(List *exprs, RangeTblEntry *source_rte) {
	AttrNumber attno = 0;

	foreach_ptr(Node, expr, exprs) {
		Node *source_expr = strip_implicit_coercions(expr);

		attno++;
		if (!IsA(source_expr, Var) || castNode(Var, source_expr)->varattno != attno) {
			return true;
		}
	}

	return attno != list_length(source_rte->eref->colnames);
}

static bool
is_system_sampling(const char *tsm_name, int num_args) {
	return (pg_strcasecmp(tsm_name, "system") == 0) && (num_args == 1);
}

static bool
is_bernoulli_sampling(const char *tsm_name, int num_args) {
	return (pg_strcasecmp(tsm_name, "bernoulli") == 0) && (num_args == 1);
}

void
pgducklake_add_tablesample_percent(const char *tsm_name, StringInfo buf, int num_args) {
	if (!(is_system_sampling(tsm_name, num_args) || is_bernoulli_sampling(tsm_name, num_args))) {
		return;
	}
	appendStringInfoChar(buf, '%');
}

/*
 * DuckDB LIKE has no default escape character, so force `\` via an ESCAPE
 * clause. The deparser calls these prefix/middle/suffix helpers per operator-
 * expr to wrap LIKE-ish expressions.
 */

struct PGDuckDBGetOperExprContext {
	const char *pg_op_name;
	const char *duckdb_op_name;
	const char *escape_pattern;
	bool is_likeish_op;
	bool is_negated;
	bool is_date_difference;
};

static bool
IsIntegerType(Oid type_oid) {
	return type_oid == INT2OID || type_oid == INT4OID || type_oid == INT8OID;
}

void *
pg_duckdb_get_oper_expr_make_ctx(const char *op_name, Node **arg1, Node **arg2) {
	auto ctx = (PGDuckDBGetOperExprContext *)palloc0(sizeof(PGDuckDBGetOperExprContext));
	ctx->pg_op_name = op_name;
	ctx->is_likeish_op = false;
	ctx->is_negated = false;
	ctx->escape_pattern = "'\\'";

	if (strcmp(op_name, "~~") == 0) {
		ctx->duckdb_op_name = "LIKE";
		ctx->is_likeish_op = true;
		ctx->is_negated = false;
	} else if (strcmp(op_name, "~~*") == 0) {
		ctx->duckdb_op_name = "ILIKE";
		ctx->is_likeish_op = true;
		ctx->is_negated = false;
	} else if (strcmp(op_name, "!~~") == 0) {
		ctx->duckdb_op_name = "LIKE";
		ctx->is_likeish_op = true;
		ctx->is_negated = true;
	} else if (strcmp(op_name, "!~~*") == 0) {
		ctx->duckdb_op_name = "ILIKE";
		ctx->is_likeish_op = true;
		ctx->is_negated = true;
	} else if (strcmp(op_name, "/") == 0 && IsIntegerType(exprType(*arg1)) && IsIntegerType(exprType(*arg2))) {
		/* Postgres truncates towards zero; DuckDB's / is always a floating point division, // is the integer one. */
		ctx->duckdb_op_name = "//";
	} else if (strcmp(op_name, "-") == 0 && exprType(*arg1) == DATEOID && exprType(*arg2) == DATEOID) {
		/* An integer in Postgres, but a BIGINT in DuckDB. */
		ctx->is_date_difference = true;
	}

	if (ctx->is_likeish_op && IsA(*arg2, FuncExpr)) {
		/*
		 * Postgres parses "x LIKE p ESCAPE e" into "x ~~ like_escape(p, e)", for ILIKE too. Any other function call
		 * is part of the pattern itself and keeps the default escape character.
		 */
		auto arg2_func = (FuncExpr *)*arg2;
		if (arg2_func->funcid == F_LIKE_ESCAPE_TEXT_TEXT || arg2_func->funcid == F_LIKE_ESCAPE_BYTEA_BYTEA) {
			*arg2 = (Node *)linitial(arg2_func->args);
			ctx->escape_pattern =
			    pgducklake_deparse_expression((Node *)lsecond(arg2_func->args), nullptr, false, false);
		}
	}

	return ctx;
}

void
pg_duckdb_get_oper_expr_prefix(StringInfo buf, void *vctx) {
	auto ctx = static_cast<PGDuckDBGetOperExprContext *>(vctx);
	if (ctx->is_likeish_op && ctx->is_negated) {
		appendStringInfo(buf, "NOT (");
	} else if (ctx->is_date_difference) {
		appendStringInfoChar(buf, '(');
	}
}

void
pg_duckdb_get_oper_expr_middle(StringInfo buf, void *vctx) {
	auto ctx = static_cast<PGDuckDBGetOperExprContext *>(vctx);
	auto op = ctx->duckdb_op_name ? ctx->duckdb_op_name : ctx->pg_op_name;
	appendStringInfo(buf, " %s ", op);
}

void
pg_duckdb_get_oper_expr_suffix(StringInfo buf, void *vctx) {
	auto ctx = static_cast<PGDuckDBGetOperExprContext *>(vctx);
	if (ctx->is_likeish_op) {
		appendStringInfo(buf, " ESCAPE %s", ctx->escape_pattern);

		if (ctx->is_negated) {
			appendStringInfo(buf, ")");
		}
	} else if (ctx->is_date_difference) {
		appendStringInfoString(buf, ")::integer");
	}
}

/* Vendored from PG's heap.c (not header-exposed): cooks a raw CHECK expr. */
static Node *
cookConstraint(ParseState *pstate, Node *raw_constraint, char *relname) {
	Node *expr = transformExpr(pstate, raw_constraint, EXPR_KIND_CHECK_CONSTRAINT);
	expr = coerce_to_boolean(pstate, expr, "CHECK");
	assign_expr_collations(pstate, expr);
	if (list_length(pstate->p_rtable) != 1)
		ereport(ERROR, (errcode(ERRCODE_INVALID_COLUMN_REFERENCE),
		                errmsg("only table \"%s\" can be referenced in check constraint", relname)));
	return expr;
}

} // extern "C"

namespace pgducklake {

/*
 * DuckDB CREATE TABLE for the relation. UNIQUE/PRIMARY KEY are excluded because
 * they would trigger PG index creation.
 */
std::string
GetTableDef(Oid relation_oid) {
	Relation relation = relation_open(relation_oid, AccessShareLock);
	const char *relation_name = pgducklake_relation_name(relation_oid);
	const char *postgres_schema_name = get_namespace_name_or_temp(relation->rd_rel->relnamespace);
	const char *db_and_schema = DbAndSchemaString(postgres_schema_name, pgducklake::IsDucklakeRelation(relation));

	StringInfoData buffer;
	initStringInfo(&buffer);

	if (relation->rd_rel->relkind == RELKIND_PARTITIONED_TABLE) {
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("Using duckdb as a table access method on a partitioned table is not supported")));
	} else if (relation->rd_rel->relkind != RELKIND_RELATION) {
		elog(ERROR, "Only regular tables are supported in DuckDB");
	}

	if (relation->rd_rel->relispartition) {
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("DuckDB tables cannot be used as a partition")));
	}

	appendStringInfo(&buffer, "CREATE SCHEMA IF NOT EXISTS %s; ", db_and_schema);

	appendStringInfoString(&buffer, "CREATE ");
	appendStringInfo(&buffer, "TABLE %s (", relation_name);

	if (list_length(RelationGetFKeyList(relation)) > 0) {
		elog(ERROR, "DuckDB tables do not support foreign keys");
	}

	List *relation_context = pgducklake_deparse_context_for(relation_name, relation_oid);

	TupleDesc tuple_descriptor = RelationGetDescr(relation);
	TupleConstr *tuple_constraints = tuple_descriptor->constr;
	AttrDefault *default_value_list = tuple_constraints ? tuple_constraints->defval : NULL;

	bool first_column_printed = false;
	AttrNumber default_value_index = 0;
	for (int i = 0; i < tuple_descriptor->natts; i++) {
		Form_pg_attribute column = TupleDescAttr(tuple_descriptor, i);

		if (column->attisdropped) {
			continue;
		}

		const char *column_name = NameStr(column->attname);

		auto duck_type = pgducklake::ConvertPostgresToDuckColumnType(column);
		pgducklake::GetPostgresDuckDBType(duck_type, true);

		// DuckDB stores ducklake.variant as VARIANT, not as VARCHAR.
		const char *column_type_name = column->atttypid == pgducklake::VariantOid()
		                                   ? "VARIANT"
		                                   : format_type_with_typemod(column->atttypid, column->atttypmod);

		if (first_column_printed) {
			appendStringInfoString(&buffer, ", ");
		}
		first_column_printed = true;

		appendStringInfo(&buffer, "%s ", quote_identifier(column_name));
		appendStringInfoString(&buffer, column_type_name);

		if (column->attcompression) {
			elog(ERROR, "Column compression is not supported in DuckDB");
		}

		if (column->attidentity) {
			elog(ERROR, "Identity columns are not supported in DuckDB");
		}

		if (column->atthasdef) {
			Assert(tuple_constraints != NULL);
			Assert(default_value_list != NULL);

			AttrDefault *default_value = &(default_value_list[default_value_index]);
			default_value_index++;

			Assert(default_value->adnum == (i + 1));
			Assert(default_value_index <= tuple_constraints->num_defval);

			Node *default_node = (Node *)stringToNode(default_value->adbin);
			char *default_string = pgducklake_deparse_expression(default_node, relation_context, false, false);

			if (!column->attgenerated) {
				appendStringInfo(&buffer, " DEFAULT %s", default_string);
			} else if (column->attgenerated == ATTRIBUTE_GENERATED_STORED) {
				elog(ERROR, "DuckDB does not support STORED generated columns");
			} else {
				elog(ERROR, "Unknown generated column type");
			}
		}

		if (column->attnotnull) {
			appendStringInfoString(&buffer, " NOT NULL");
		}

		Oid collation = column->attcollation;
		if (collation != InvalidOid && collation != DEFAULT_COLLATION_OID && !pgducklake::pg::IsCLocale(collation)) {
			elog(ERROR, "DuckDB does not support column collations");
		}
	}

	AttrNumber constraint_count = tuple_constraints ? tuple_constraints->num_check : 0;
	ConstrCheck *check_constraint_list = tuple_constraints ? tuple_constraints->check : NULL;

	for (AttrNumber i = 0; i < constraint_count; i++) {
		ConstrCheck *check_constraint = &(check_constraint_list[i]);
		Node *check_node = (Node *)stringToNode(check_constraint->ccbin);
		char *check_string = pgducklake_deparse_expression(check_node, relation_context, false, false);

		if (first_column_printed || i > 0) {
			appendStringInfoString(&buffer, ", ");
		}

		appendStringInfo(&buffer, "CONSTRAINT %s CHECK ", quote_identifier(check_constraint->ccname));
		appendStringInfoString(&buffer, "(");
		appendStringInfoString(&buffer, check_string);
		appendStringInfoString(&buffer, ")");
	}

	appendStringInfoString(&buffer, ")");

	if (!pgducklake::IsDucklakeRelation(relation)) {
		elog(ERROR, "Relation %u uses a table AM not registered with pg_ducklake", relation_oid);
	}

	if (relation->rd_options) {
		elog(ERROR, "Storage options are not supported in DuckDB");
	}

	relation_close(relation, AccessShareLock);

	return std::string(buffer.data);
}

std::string
GetRenameRelationDef(Oid relation_oid, RenameStmt *rename_stmt) {
	if (rename_stmt->renameType != OBJECT_TABLE && rename_stmt->renameType != OBJECT_VIEW &&
	    rename_stmt->renameType != OBJECT_COLUMN) {
		elog(ERROR, "Only renaming tables and columns is supported in DuckDB");
	}

	Relation relation = relation_open(relation_oid, AccessShareLock);

	const char *postgres_schema_name = get_namespace_name_or_temp(relation->rd_rel->relnamespace);
	const char *db_and_schema = DbAndSchemaString(postgres_schema_name, pgducklake::IsDucklakeRelation(relation));
	const char *old_table_name = psprintf("%s.%s", db_and_schema, quote_identifier(rename_stmt->relation->relname));

	const char *relation_type = "TABLE";
	if (relation->rd_rel->relkind == RELKIND_VIEW) {
		relation_type = "VIEW";
	}

	StringInfoData buffer;
	initStringInfo(&buffer);

	if (rename_stmt->subname) {
		appendStringInfo(&buffer, "ALTER %s %s RENAME COLUMN %s TO %s;", relation_type, old_table_name,
		                 quote_identifier(rename_stmt->subname), quote_identifier(rename_stmt->newname));

	} else {
		appendStringInfo(&buffer, "ALTER %s %s RENAME TO %s;", relation_type, old_table_name,
		                 quote_identifier(rename_stmt->newname));
	}

	relation_close(relation, AccessShareLock);

	return std::string(buffer.data);
}

/*
 * DuckDB does not support multiple ALTER subcommands in one statement, so each
 * subcommand is emitted as its own ALTER TABLE.
 */
std::string
GetAlterTableDef(Oid relation_oid, AlterTableStmt *alter_stmt) {
	Relation relation = relation_open(relation_oid, AccessShareLock);
	const char *relation_name = pgducklake_relation_name(relation_oid);

	StringInfoData buffer;
	initStringInfo(&buffer);

	if (get_rel_relkind(relation_oid) != RELKIND_RELATION) {
		elog(ERROR, "Only regular tables are supported in DuckDB");
	}

	if (list_length(RelationGetFKeyList(relation)) > 0) {
		elog(ERROR, "DuckDB tables do not support foreign keys");
	}

	List *relation_context = pgducklake_deparse_context_for(relation_name, relation_oid);
	ParseState *pstate = make_parsestate(NULL);
	ParseNamespaceItem *nsitem = addRangeTableEntryForRelation(pstate, relation, AccessShareLock, NULL, false, true);
	addNSItemToQuery(pstate, nsitem, true, true, true);

	foreach_node(AlterTableCmd, cmd, alter_stmt->cmds) {
		appendStringInfo(&buffer, "ALTER TABLE %s ", relation_name);

		switch (cmd->subtype) {
		case AT_AddColumn: {
			ColumnDef *col = castNode(ColumnDef, cmd->def);
			TupleDesc tupdesc = BuildDescForRelation(list_make1(col));
			Form_pg_attribute attribute = TupleDescAttr(tupdesc, 0);
			const char *column_fq_type = format_type_with_typemod(attribute->atttypid, attribute->atttypmod);

			appendStringInfo(&buffer, "ADD COLUMN %s %s", quote_identifier(col->colname), column_fq_type);
			foreach_node(Constraint, constraint, col->constraints) {
				switch (constraint->contype) {
				case CONSTR_NULL: {
					appendStringInfoString(&buffer, " NULL");
					break;
				}
				case CONSTR_NOTNULL: {
					appendStringInfoString(&buffer, " NOT NULL");
					break;
				}
				case CONSTR_DEFAULT: {
					if (constraint->raw_expr) {
						auto expr = cookDefault(pstate, constraint->raw_expr, attribute->atttypid, attribute->atttypmod,
						                        col->colname, attribute->attgenerated);
						char *default_string = pgducklake_deparse_expression(expr, relation_context, false, false);
						appendStringInfo(&buffer, " DEFAULT %s", default_string);
					}
					break;
				}
				case CONSTR_CHECK: {
					appendStringInfo(&buffer, "CHECK ");
					auto expr = cookConstraint(pstate, constraint->raw_expr, RelationGetRelationName(relation));
					char *check_string = pgducklake_deparse_expression(expr, relation_context, false, false);
					appendStringInfo(&buffer, "(%s); ", check_string);
					break;
				}
				case CONSTR_PRIMARY: {
					appendStringInfoString(&buffer, " PRIMARY KEY");
					break;
				}
				case CONSTR_UNIQUE: {
					appendStringInfoString(&buffer, " UNIQUE");
					break;
				}
				default:
					elog(ERROR, "pg_duckdb does not support this ALTER TABLE yet");
				}
			}

			if (col->collClause || col->collOid != InvalidOid) {
				elog(ERROR, "Column collations are not supported in DuckDB");
			}

			appendStringInfoString(&buffer, "; ");
			break;
		}

		case AT_AlterColumnType: {
			const char *column_name = cmd->name;
			ColumnDef *col = castNode(ColumnDef, cmd->def);
			TupleDesc tupdesc = BuildDescForRelation(list_make1(col));
			Form_pg_attribute attribute = TupleDescAttr(tupdesc, 0);
			const char *column_fq_type = format_type_with_typemod(attribute->atttypid, attribute->atttypmod);

			appendStringInfo(&buffer, "ALTER COLUMN %s TYPE %s; ", quote_identifier(column_name), column_fq_type);
			break;
		}

		case AT_DropColumn: {
			appendStringInfo(&buffer, "DROP COLUMN %s", quote_identifier(cmd->name));

			if (cmd->behavior == DROP_CASCADE) {
				appendStringInfoString(&buffer, " CASCADE");
			} else if (cmd->behavior == DROP_RESTRICT) {
				appendStringInfoString(&buffer, " RESTRICT");
			}

			appendStringInfoString(&buffer, "; ");
			break;
		}

		case AT_ColumnDefault: {
			const char *column_name = cmd->name;
			AttrNumber attnum = get_attnum(relation_oid, column_name);
			if (attnum <= 0) {
				elog(ERROR, "Column \"%s\" not found in relation \"%s\"", column_name,
				     RelationGetRelationName(relation));
			}
			Form_pg_attribute attribute = TupleDescAttr(RelationGetDescr(relation), attnum - 1);

			if (cmd->def) {
				auto expr = cookDefault(pstate, cmd->def, attribute->atttypid, attribute->atttypmod, column_name,
				                        attribute->attgenerated);
				char *default_string = pgducklake_deparse_expression(expr, relation_context, false, false);
				appendStringInfo(&buffer, "ALTER COLUMN %s SET DEFAULT %s; ", quote_identifier(column_name),
				                 default_string);
			} else {
				appendStringInfo(&buffer, "ALTER COLUMN %s DROP DEFAULT; ", quote_identifier(column_name));
			}
			break;
		}

		case AT_DropNotNull: {
			appendStringInfo(&buffer, "ALTER COLUMN %s DROP NOT NULL; ", quote_identifier(cmd->name));
			break;
		}

		case AT_SetNotNull: {
			appendStringInfo(&buffer, "ALTER COLUMN %s SET NOT NULL; ", quote_identifier(cmd->name));
			break;
		}

		case AT_AddConstraint: {
			Constraint *constraint = castNode(Constraint, cmd->def);

			appendStringInfoString(&buffer, "ADD ");

			switch (constraint->contype) {
			case CONSTR_CHECK: {
				appendStringInfo(&buffer, "CONSTRAINT %s CHECK ",
				                 quote_identifier(constraint->conname ? constraint->conname : ""));

				auto expr = cookConstraint(pstate, constraint->raw_expr, RelationGetRelationName(relation));
				char *check_string = pgducklake_deparse_expression(expr, relation_context, false, false);

				appendStringInfo(&buffer, "(%s); ", check_string);
				break;
			}

			case CONSTR_PRIMARY: {
				appendStringInfoString(&buffer, "PRIMARY KEY (");
				ListCell *cell;
				bool first = true;
				foreach (cell, constraint->keys) {
					char *key = strVal(lfirst(cell));
					if (!first) {
						appendStringInfoString(&buffer, ", ");
					}
					appendStringInfoString(&buffer, quote_identifier(key));
					first = false;
				}
				appendStringInfoString(&buffer, "); ");
				break;
			}

			case CONSTR_UNIQUE: {
				appendStringInfoString(&buffer, "UNIQUE (");
				ListCell *ucell;
				bool ufirst = true;
				foreach (ucell, constraint->keys) {
					char *key = strVal(lfirst(ucell));
					if (!ufirst) {
						appendStringInfoString(&buffer, ", ");
					}
					appendStringInfoString(&buffer, quote_identifier(key));
					ufirst = false;
				}
				appendStringInfoString(&buffer, "); ");
				break;
			}

			default: {
				elog(ERROR, "DuckDB does not support this constraint type");
				break;
			}
			}
			break;
		}

		case AT_DropConstraint: {
			appendStringInfo(&buffer, "DROP CONSTRAINT %s", quote_identifier(cmd->name));

			if (cmd->behavior == DROP_CASCADE) {
				appendStringInfoString(&buffer, " CASCADE");
			} else if (cmd->behavior == DROP_RESTRICT) {
				appendStringInfoString(&buffer, " RESTRICT");
			}

			appendStringInfoString(&buffer, "; ");
			break;
		}

		case AT_SetRelOptions:
		case AT_ResetRelOptions: {
			List *options = (List *)cmd->def;
			bool is_set = (cmd->subtype == AT_SetRelOptions);

			if (is_set) {
				appendStringInfoString(&buffer, "SET (");
			} else {
				appendStringInfoString(&buffer, "RESET (");
			}

			ListCell *cell;
			bool first = true;
			foreach (cell, options) {
				DefElem *def = (DefElem *)lfirst(cell);
				if (!first) {
					appendStringInfoString(&buffer, ", ");
				}

				appendStringInfoString(&buffer, quote_identifier(def->defname));

				if (is_set && def->arg) {
					char *val = NULL;
					if (IsA(def->arg, String)) {
						val = strVal(def->arg);
						appendStringInfo(&buffer, " = %s", quote_literal_cstr(val));
					} else if (IsA(def->arg, Integer)) {
						val = psprintf("%d", intVal(def->arg));
						appendStringInfo(&buffer, " = %s", val);
					} else {
						elog(ERROR, "Unsupported option value type");
					}
				}

				first = false;
			}

			appendStringInfoString(&buffer, "); ");
			break;
		}

		default:
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			                errmsg("DuckDB does not support this ALTER TABLE command")));
		}
	}

	relation_close(relation, AccessShareLock);

	return std::string(buffer.data);
}
} // namespace pgducklake
