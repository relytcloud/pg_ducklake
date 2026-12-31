#pragma once

#include "postgres.h"
#include "fmgr.h"

/* Rename vendor/pg_ruleutils.h functions to pgducklake_* to avoid conflicts with PostgreSQL's. */
#define pg_get_indexdef_string           pgducklake_pg_get_indexdef_string
#define pg_get_indexdef_columns          pgducklake_pg_get_indexdef_columns
#define pg_get_indexdef_columns_extended pgducklake_pg_get_indexdef_columns_extended
#define pg_get_querydef                  pgducklake_pg_get_querydef_internal
#define pg_get_partkeydef_columns        pgducklake_pg_get_partkeydef_columns
#define pg_get_partconstrdef_string      pgducklake_pg_get_partconstrdef_string
#define pg_get_constraintdef_command     pgducklake_pg_get_constraintdef_command
#define deparse_expression               pgducklake_deparse_expression
#define deparse_context_for              pgducklake_deparse_context_for
#define deparse_context_for_plan_tree    pgducklake_deparse_context_for_plan_tree
#define set_deparse_context_plan         pgducklake_set_deparse_context_plan
#define select_rtable_names_for_explain  pgducklake_select_rtable_names_for_explain
#define generate_collation_name          pgducklake_generate_collation_name
#define generate_opclass_name            pgducklake_generate_opclass_name
#define get_range_partbound_string       pgducklake_get_range_partbound_string
#define pg_get_statisticsobjdef_string   pgducklake_pg_get_statisticsobjdef_string
#define get_list_partvalue_string        pgducklake_get_list_partvalue_string

/* A relation inside a deparsed query may be replaced by a FROM item that also reads its volatile buffer. */
#define generate_qualified_relation_name          pgducklake_relation_name
#define generate_relation_name(relid, namespaces) pgducklake_query_relation_name(relid)

#define declare_pgducklake_ruleutils_function(original_name) extern Datum pgducklake_##original_name(PG_FUNCTION_ARGS);

#define pg_get_viewdef           pgducklake_pg_get_viewdef
#define pg_get_viewdef_ext       pgducklake_pg_get_viewdef_ext
#define pg_get_viewdef_wrap      pgducklake_pg_get_viewdef_wrap
#define pg_get_viewdef_name      pgducklake_pg_get_viewdef_name
#define pg_get_viewdef_name_ext  pgducklake_pg_get_viewdef_name_ext
#define pg_get_triggerdef        pgducklake_pg_get_triggerdef
#define pg_get_triggerdef_ext    pgducklake_pg_get_triggerdef_ext
#define pg_get_indexdef_name     pgducklake_pg_get_indexdef_name
#define pg_get_indexdef_name_ext pgducklake_pg_get_indexdef_name_ext
declare_pgducklake_ruleutils_function(pg_get_viewdef);
declare_pgducklake_ruleutils_function(pg_get_viewdef_ext);
declare_pgducklake_ruleutils_function(pg_get_viewdef_wrap);
declare_pgducklake_ruleutils_function(pg_get_viewdef_name);
declare_pgducklake_ruleutils_function(pg_get_viewdef_name_ext);
declare_pgducklake_ruleutils_function(pg_get_triggerdef);
declare_pgducklake_ruleutils_function(pg_get_triggerdef_ext);
declare_pgducklake_ruleutils_function(pg_get_indexdef);
declare_pgducklake_ruleutils_function(pg_get_indexdef_ext);
