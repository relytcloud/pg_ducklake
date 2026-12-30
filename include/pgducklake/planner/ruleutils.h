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

/*
 * Deparser hook surface; stays C-compatible because the vendored ruleutils
 * includes this header as C. Each wrapper applies the generic rule then
 * iterates registered hooks until one handles the node. Hooks are OBJECT-SCOPED:
 * each handles only the types/relations/functions it owns and otherwise declines
 * so the wrapper falls through to the next hook (then PG's built-in default).
 */

// Function name override (e.g. "system.main.f"); palloc'd name, or NULL to decline.
typedef char *(*pgducklake_function_name_hook_t)(Oid funcid, bool *use_variadic_p);
void Register_pgducklake_function_name(pgducklake_function_name_hook_t fn);
char *pgducklake_function_name(Oid funcid, bool *use_variadic_p);

// Override the entire qualified relation name; palloc'd name, or NULL to decline.
typedef char *(*pgducklake_relation_name_hook_t)(Oid relid);
void Register_pgducklake_relation_name(pgducklake_relation_name_hook_t fn);

// Replace a relation referenced by a deparsed query with other FROM-item text
// (e.g. a parenthesized subquery); palloc'd text, or NULL to decline.
typedef char *(*pgducklake_query_relation_hook_t)(Oid relid);
void Register_pgducklake_query_relation(pgducklake_query_relation_hook_t fn);

// CREATE TABLE column-type-name override is a DuckdbRuleutils virtual; see pgducklake/pgducklake_ddl.hpp.

// Is this a parser-only "fake" PG type that must not be cast-emitted to DuckDB?
typedef bool (*pgducklake_is_fake_type_hook_t)(Oid type_oid);
void Register_pgducklake_is_fake_type(pgducklake_is_fake_type_hook_t fn);
bool pgducklake_is_fake_type(Oid type_oid);

// Is this Var of a "row" passthrough type (expanded to <ref>.*)?
typedef bool (*pgducklake_var_is_duckdb_row_hook_t)(Var *var);
void Register_pgducklake_var_is_duckdb_row(pgducklake_var_is_duckdb_row_hook_t fn);
bool pgducklake_var_is_duckdb_row(Var *var);

// Does this set-returning function return a "row" type?
typedef bool (*pgducklake_func_returns_duckdb_row_hook_t)(RangeTblFunction *rtfunc);
void Register_pgducklake_func_returns_duckdb_row(pgducklake_func_returns_duckdb_row_hook_t fn);
bool pgducklake_func_returns_duckdb_row(RangeTblFunction *rtfunc);

// Decide the showtype for a Const cast: -1 suppresses the cast, the passed-in
// showtype keeps it.
typedef int (*pgducklake_show_type_hook_t)(Const *constval, int original_showtype);
void Register_pgducklake_show_type(pgducklake_show_type_hook_t fn);
int pgducklake_show_type(Const *constval, int original_showtype);
// Name of the type get_const_expr casts a constant to; extval is the constant's output-function text.
const char *pgducklake_const_type_name(Const *constval, const char *extval);

// Override for Const literals whose PG text form DuckDB misreads (e.g. bytea);
// writes to buf and returns true if handled, else deparser uses simple_quote_literal.
bool pgducklake_deparse_const_literal(Const *constval, StringInfo buf);

// Strip the first subscript of a `r['c']` ref into buf (-> `r.c`). Return the
// shortened ref if handled, or the input sbsref unchanged to decline.
typedef SubscriptingRef *(*pgducklake_strip_first_subscript_hook_t)(SubscriptingRef *sbsref, StringInfo buf);
void Register_pgducklake_strip_first_subscript(pgducklake_strip_first_subscript_hook_t fn);
SubscriptingRef *pgducklake_strip_first_subscript(SubscriptingRef *sbsref, StringInfo buf);

// db.schema resolution: return (db_name, schema_name) 2-list for relations of
// the hook's table AM, or NULL to decline. Unclaimed relations fall back to the
// "pgduckdb" catalog name, under which the worker reads plain PG relations.
typedef List *(*pgducklake_db_and_schema_hook_t)(const char *postgres_schema_name, const char *table_am_name);
void Register_pgducklake_db_and_schema(pgducklake_db_and_schema_hook_t fn);

// Row reference expansion (`<ref>.*` at top level, `<ref>` otherwise); generic,
// with no hook. Called once a row-type predicate above has matched.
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
 * pgducklake::DuckdbRuleutils in pgducklake/pgducklake_ddl.hpp, called directly rather than
 * through this (C) vendored-ruleutils surface.
 */

#ifdef __cplusplus
}
#endif

#endif /* PGDUCKLAKE_RULEUTILS_H */
