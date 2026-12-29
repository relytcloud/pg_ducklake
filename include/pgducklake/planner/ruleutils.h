#ifndef PGDUCKLAKE_RULEUTILS_H
#define PGDUCKLAKE_RULEUTILS_H

#include "postgres.h"
#include "lib/stringinfo.h"
#include "pgducklake/vendor/pg_list.hpp"

#ifdef __cplusplus
extern "C" {
#endif

/* Forward decls only; includers pull the full PG node definitions themselves. */
struct Var;
struct Const;
struct FuncExpr;
struct Query;
struct RangeTblEntry;
struct RangeTblFunction;
struct SubscriptingRef;

/* Functions the vendored ruleutils calls; C-compatible because it includes this header as C. */

// Function name override (e.g. "system.main.f"); palloc'd name, or NULL for the default.
char *pgducklake_function_name(Oid funcid, bool *use_variadic_p);

// Is this a parser-only "fake" PG type that must not be cast-emitted to DuckDB?
bool pgducklake_is_fake_type(Oid type_oid);

// Is this Var of a "row" passthrough type (expanded to <ref>.*)?
bool pgducklake_var_is_duckdb_row(Var *var);

// Does this set-returning function return a "row" type?
bool pgducklake_func_returns_duckdb_row(RangeTblFunction *rtfunc);

// Decide the showtype for a Const cast: -1 suppresses the cast, the passed-in
// showtype keeps it.
int pgducklake_show_type(Const *constval, int original_showtype);
// Name of the type get_const_expr casts a constant to; extval is the constant's output-function text.
const char *pgducklake_const_type_name(Const *constval, const char *extval);
// Writes an array constant as a DuckDB list literal; false if constval is not a non-NULL array.
bool pgducklake_append_array_const(Const *constval, StringInfo buf, int showtype);

// A length coercion DuckDB does not do like Postgres is deparsed as a cast without typmod (first function), which
// the second then replaces, from cast_start in buf, by an expression that applies the typmod.
int32 pgducklake_length_coercion_cast_typmod(FuncExpr *expr, int32 typmod);
void pgducklake_apply_length_coercion(StringInfo buf, int cast_start, FuncExpr *expr, int32 typmod);

// Writes the cast of arg (just written to buf) to NUMERIC or NUMERIC[] without precision; false for any other cast.
bool pgducklake_append_numeric_cast(StringInfo buf, const Node *arg, Oid result_type, int32 result_typmod);
// Rewrites the argument, written to buf from arg_start, of a function that rounds a NUMERIC DuckDB has as a DOUBLE.
void pgducklake_apply_numeric_rounding_arg(StringInfo buf, int arg_start, const FuncExpr *expr, int arg_index);

// Casts the function or window function call just written to buf to its Postgres result type if that is integer or
// smallint; many such functions return a BIGINT or UBIGINT in DuckDB.
void pgducklake_append_result_cast(StringInfo buf, const Node *expr);

// Override for Const literals whose PG text form DuckDB misreads (e.g. bytea);
// writes to buf and returns true if handled, else deparser uses simple_quote_literal.
bool pgducklake_deparse_const_literal(Const *constval, StringInfo buf);

// Strip the first subscript of a `r['c']` ref into buf (-> `r.c`). Return the
// shortened ref if handled, or the input sbsref unchanged.
SubscriptingRef *pgducklake_strip_first_subscript(SubscriptingRef *sbsref, StringInfo buf);

// Row reference expansion (`<ref>.*` at top level, `<ref>` otherwise).
// Called once a row-type predicate above has matched.
char *pgducklake_write_row_refname(StringInfo buf, char *refname, bool is_top_level);

bool pgducklake_is_not_default_expr(Node *node, void *context);
bool pgducklake_insert_source_needs_reorder(List *exprs, RangeTblEntry *source_rte);
void pgducklake_add_tablesample_percent(const char *tsm_name, StringInfo buf, int num_args);

char *pgducklake_relation_name(Oid relid);
char *pgducklake_query_relation_name(Oid relid);
char *pgducklake_get_querydef(Query *);

/* The CREATE/ALTER/RENAME TABLE deparsers are C++: pgducklake/planner/ddl_ruleutils.hpp. */

#ifdef __cplusplus
}
#endif

#endif /* PGDUCKLAKE_RULEUTILS_H */
