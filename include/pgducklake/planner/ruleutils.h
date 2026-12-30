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
struct Query;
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
bool is_system_sampling(const char *tsm_name, int num_args);
bool is_bernoulli_sampling(const char *tsm_name, int num_args);
void pgducklake_add_tablesample_percent(const char *tsm_name, StringInfo buf, int num_args);

char *pgducklake_relation_name(Oid relid);
char *pgducklake_query_relation_name(Oid relid);
char *pgducklake_get_querydef(Query *);
const char *pgducklake_db_and_schema_string(const char *postgres_schema_name, const char *table_am_name);

/*
 * CREATE/ALTER/RENAME TABLE deparsers and their customization points live on
 * pgducklake::Ruleutils in pgducklake/planner/ddl_ruleutils.hpp, called directly rather than
 * through this (C) vendored-ruleutils surface.
 */

#ifdef __cplusplus
}
#endif

#endif /* PGDUCKLAKE_RULEUTILS_H */
