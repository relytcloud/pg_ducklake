#include "pgducklake/constants.hpp"
#include "pgducklake/direct_insert/copy_from.hpp"
#include "pgducklake/create_options.hpp"
#include "pgducklake/direct_insert/direct_insert.hpp"
#include "pgducklake/duckdb_manager.hpp"
#include "pgducklake/duckdb_worker.hpp"
#include "pgducklake/ducklake_fdw.hpp"
#include "pgducklake/ducklake_table.hpp"
#include "pgducklake/ducklake_types.hpp"
#include "pgducklake/functions.hpp"
#include "pgducklake/guc.hpp"
#include "pgducklake/sorted_by.hpp"
#include "pgducklake/volatile_buffer.hpp"

#include <string>

#include "pgddb/pgddb_planner.hpp"
#include "pgddb/pgddb_table_am.hpp"

extern "C" {
#include "postgres.h"

#include "access/relation.h"
#include "access/table.h"
#include "access/xact.h"
#include "catalog/heap.h"
#include "catalog/namespace.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "commands/defrem.h"
#include "executor/executor.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "nodes/parsenodes.h"
#include "nodes/plannodes.h"
#include "optimizer/planner.h"
#include "parser/analyze.h"
#include "parser/parsetree.h"
#include "parser/parse_func.h"
#include "tcop/tcopprot.h"
#include "tcop/utility.h"
#include "utils/builtins.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"

#include "pgddb/pgddb_ruleutils.h"
}

#include "pgddb/pgddb_node.hpp"

namespace {

planner_hook_type prev_planner_hook = NULL;
ExecutorStart_hook_type prev_executor_start_hook = NULL;
ProcessUtility_hook_type prev_process_utility_hook = NULL;

/* Cached function OIDs for variant extract -- indexed by
 * {is_arrow, is_int_arg}: [0]=-> text, [1]=-> int, [2]=->> text, [3]=->> int */
static Oid variant_funcoids[4] = {InvalidOid, InvalidOid, InvalidOid, InvalidOid};

static Oid
LookupVariantFunc(const char *name, Oid arg2_type, Oid variant_type_oid) {
	List *func_name = list_make2(makeString(pstrdup(PGDUCKLAKE_PG_SCHEMA)), makeString(pstrdup(name)));
	Oid args[2] = {variant_type_oid, arg2_type};
	return LookupFuncName(func_name, 2, args, true);
}

static void
EnsureVariantFuncOids(Oid variant_type_oid) {
	if (OidIsValid(variant_funcoids[0]) && OidIsValid(variant_funcoids[1]) && OidIsValid(variant_funcoids[2]) &&
	    OidIsValid(variant_funcoids[3]))
		return;
	variant_funcoids[0] = LookupVariantFunc("pg_variant_extract_json", TEXTOID, variant_type_oid);
	variant_funcoids[1] = LookupVariantFunc("pg_variant_extract_json_idx", INT4OID, variant_type_oid);
	variant_funcoids[2] = LookupVariantFunc("pg_variant_extract", TEXTOID, variant_type_oid);
	variant_funcoids[3] = LookupVariantFunc("pg_variant_extract_idx", INT4OID, variant_type_oid);
}

static void
InvalidateVariantCaches() {
	for (int i = 0; i < 4; i++)
		variant_funcoids[i] = InvalidOid;
}

struct VariantOpMutatorCtx {
	Oid variant_type_oid;
};

static bool
HasVariantOpWalker(Node *node, void *ctx_ptr) {
	if (node == NULL)
		return false;

	if (IsA(node, OpExpr)) {
		OpExpr *op = (OpExpr *)node;
		if (list_length(op->args) == 2) {
			auto *ctx = (VariantOpMutatorCtx *)ctx_ptr;
			Node *arg1 = (Node *)linitial(op->args);
			if (exprType(arg1) == ctx->variant_type_oid)
				return true;
		}
	}

	if (IsA(node, Query)) {
#if PG_VERSION_NUM >= 160000
		return query_tree_walker((Query *)node, HasVariantOpWalker, ctx_ptr, 0);
#else
		return query_tree_walker((Query *)node, (bool (*)())((void *)HasVariantOpWalker), ctx_ptr, 0);
#endif
	}

#if PG_VERSION_NUM >= 160000
	return expression_tree_walker(node, HasVariantOpWalker, ctx_ptr);
#else
	return expression_tree_walker(node, (bool (*)())((void *)HasVariantOpWalker), ctx_ptr);
#endif
}

/* DuckDB has no -> / ->> for VARIANT: rewrite these OpExprs to the
 * pg_variant_extract* FuncExpr stubs (-> keeps variant, ->> yields text). */
static Node *
RewriteVariantOpMutator(Node *node, void *ctx_ptr) {
	if (node == NULL)
		return NULL;

	if (IsA(node, Query)) {
#if PG_VERSION_NUM >= 160000
		return (Node *)query_tree_mutator((Query *)node, RewriteVariantOpMutator, ctx_ptr, 0);
#else
		return (Node *)query_tree_mutator((Query *)node, (Node * (*)())((void *)RewriteVariantOpMutator), ctx_ptr, 0);
#endif
	}

	if (!IsA(node, OpExpr))
		goto default_mutate;

	{
		auto *ctx = (VariantOpMutatorCtx *)ctx_ptr;
		OpExpr *op = (OpExpr *)node;
		if (list_length(op->args) != 2)
			goto default_mutate;

		Node *arg1 = (Node *)linitial(op->args);
		if (exprType(arg1) != ctx->variant_type_oid)
			goto default_mutate;

		/* Distinguish -> (returns variant) from ->> (returns text) via
		 * opresulttype, avoiding a get_opname() syscache lookup per node. */
		bool is_arrow = (op->opresulttype == ctx->variant_type_oid);
		bool is_text_arrow = (op->opresulttype == TEXTOID);
		if (!is_arrow && !is_text_arrow)
			goto default_mutate;

		Node *arg2 = (Node *)lsecond(op->args);
		Oid arg2_type = exprType(arg2);
		if (arg2_type != TEXTOID && arg2_type != INT4OID)
			goto default_mutate;

		EnsureVariantFuncOids(ctx->variant_type_oid);

		int idx = (is_arrow ? 0 : 2) | (arg2_type == INT4OID ? 1 : 0);
		Oid target_funcid = variant_funcoids[idx];
		Oid result_type = is_arrow ? ctx->variant_type_oid : TEXTOID;

		if (!OidIsValid(target_funcid))
			goto default_mutate;

#if PG_VERSION_NUM >= 160000
		arg1 = expression_tree_mutator(arg1, RewriteVariantOpMutator, ctx_ptr);
		arg2 = expression_tree_mutator(arg2, RewriteVariantOpMutator, ctx_ptr);
#else
		arg1 = expression_tree_mutator(arg1, (Node * (*)())((void *)RewriteVariantOpMutator), ctx_ptr);
		arg2 = expression_tree_mutator(arg2, (Node * (*)())((void *)RewriteVariantOpMutator), ctx_ptr);
#endif

		FuncExpr *func = makeNode(FuncExpr);
		func->funcid = target_funcid;
		func->funcresulttype = result_type;
		func->funcretset = false;
		func->funcvariadic = false;
		func->funcformat = COERCE_EXPLICIT_CALL;
		func->funccollid = InvalidOid;
		func->inputcollid = op->inputcollid;
		func->args = list_make2(arg1, arg2);
		func->location = op->location;
		return (Node *)func;
	}

default_mutate:
#if PG_VERSION_NUM >= 160000
	return expression_tree_mutator(node, RewriteVariantOpMutator, ctx_ptr);
#else
	return expression_tree_mutator(node, (Node * (*)())((void *)RewriteVariantOpMutator), ctx_ptr);
#endif
}

static Query *
RewriteVariantOperators(Query *parse) {
	Oid variant_oid = pgducklake::VariantOid();
	if (!OidIsValid(variant_oid))
		return parse;

	VariantOpMutatorCtx ctx = {variant_oid};
#if PG_VERSION_NUM >= 160000
	if (!query_tree_walker(parse, HasVariantOpWalker, &ctx, 0))
		return parse;
#else
	if (!query_tree_walker(parse, (bool (*)())((void *)HasVariantOpWalker), &ctx, 0))
		return parse;
#endif

#if PG_VERSION_NUM >= 160000
	return (Query *)query_tree_mutator(parse, RewriteVariantOpMutator, &ctx, 0);
#else
	return (Query *)query_tree_mutator(parse, (Node * (*)())((void *)RewriteVariantOpMutator), &ctx, 0);
#endif
}

/* Rewrite ducklake fn('t'::regclass) to the ('public', 't') text-arg overload. */
void
TryRewriteRegclassFunc(FuncExpr *func) {
	if (list_length(func->args) < 1)
		return;

	Node *first_arg = (Node *)linitial(func->args);
	if (!IsA(first_arg, Const))
		return;
	Const *regclass_const = (Const *)first_arg;
	if (regclass_const->consttype != REGCLASSOID)
		return;

	Oid ducklake_nsp = pgducklake::DucklakeNamespaceOid();
	if (!OidIsValid(ducklake_nsp))
		return;
	if (get_func_namespace(func->funcid) != ducklake_nsp)
		return;

	/* Look up the text-arg version; skip if none exists (e.g. get_partition) */
	char *func_name = get_func_name(func->funcid);
	List *func_name_list = list_make2(makeString(pstrdup(PGDUCKLAKE_PG_SCHEMA)), makeString(func_name));

	int old_nargs = list_length(func->args);
	int new_nargs = old_nargs + 1;
	Oid *new_argtypes = (Oid *)palloc(sizeof(Oid) * new_nargs);
	new_argtypes[0] = TEXTOID;
	new_argtypes[1] = TEXTOID;

	int i = 2;
	ListCell *lc;
	for_each_from(lc, func->args, 1) {
		new_argtypes[i++] = exprType((Node *)lfirst(lc));
	}

	Oid text_funcid = LookupFuncName(func_name_list, new_nargs, new_argtypes, true);
	if (!OidIsValid(text_funcid))
		return;

	if (regclass_const->constisnull)
		ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED), errmsg("table argument cannot be NULL")));

	Oid relid = DatumGetObjectId(regclass_const->constvalue);

	Oid ducklake_am_oid = get_am_oid("ducklake", false);
	Relation rel = relation_open(relid, AccessShareLock);
	Oid rel_am = rel->rd_rel->relam;
	relation_close(rel, AccessShareLock);

	if (rel_am != ducklake_am_oid)
		ereport(ERROR, (errcode(ERRCODE_WRONG_OBJECT_TYPE),
		                errmsg("table \"%s\" is not a DuckLake table", get_rel_name(relid))));

	char *schema_name = get_namespace_name(get_rel_namespace(relid));
	char *table_name = get_rel_name(relid);

	Const *schema_const = makeConst(TEXTOID, -1, InvalidOid, -1, CStringGetTextDatum(schema_name), false, false);
	Const *table_const = makeConst(TEXTOID, -1, InvalidOid, -1, CStringGetTextDatum(table_name), false, false);

	List *new_args = list_make2(schema_const, table_const);
	for_each_from(lc, func->args, 1) {
		new_args = lappend(new_args, lfirst(lc));
	}

	func->funcid = text_funcid;
	func->args = new_args;
}

bool
RewriteRegclassWalker(Node *node, void *context) {
	if (node == NULL)
		return false;

	if (IsA(node, FuncExpr))
		TryRewriteRegclassFunc((FuncExpr *)node);

	if (IsA(node, Query)) {
#if PG_VERSION_NUM >= 160000
		return query_tree_walker((Query *)node, RewriteRegclassWalker, context, 0);
#else
		return query_tree_walker((Query *)node, (bool (*)())((void *)RewriteRegclassWalker), context, 0);
#endif
	}

#if PG_VERSION_NUM >= 160000
	return expression_tree_walker(node, RewriteRegclassWalker, context);
#else
	return expression_tree_walker(node, (bool (*)())((void *)RewriteRegclassWalker), context);
#endif
}

Query *
RewriteRegclassFunctions(Query *parse) {
#if PG_VERSION_NUM >= 160000
	query_tree_walker(parse, RewriteRegclassWalker, NULL, 0);
#else
	query_tree_walker(parse, (bool (*)())((void *)RewriteRegclassWalker), NULL, 0);
#endif
	return parse;
}

/* True if any RTE's relation has a table-AM registered in libpgddb's
 * per-process registry (i.e. a ducklake-AM table for this consumer). */
static bool
QueryReferencesRegisteredTableAm(Node *node, void *context) {
	if (node == NULL)
		return false;

	if (IsA(node, Query)) {
		Query *q = (Query *)node;
		foreach_node(RangeTblEntry, rte, q->rtable) {
			if (rte->relid == InvalidOid)
				continue;
			if (pgddb::TableAmGetName(rte->relid) != nullptr)
				return true;
		}
#if PG_VERSION_NUM >= 160000
		return query_tree_walker(q, QueryReferencesRegisteredTableAm, context, 0);
#else
		return query_tree_walker(q, (bool (*)())((void *)QueryReferencesRegisteredTableAm), context, 0);
#endif
	}

#if PG_VERSION_NUM >= 160000
	return expression_tree_walker(node, QueryReferencesRegisteredTableAm, context);
#else
	return expression_tree_walker(node, (bool (*)())((void *)QueryReferencesRegisteredTableAm), context);
#endif
}

static bool
QueryReferencesDucklakeOnlyFunc(Node *node, void *context) {
	if (node == NULL)
		return false;

	if (IsA(node, FuncExpr)) {
		FuncExpr *func = castNode(FuncExpr, node);
		if (pgducklake::IsDucklakeOnlyFunction(func->funcid))
			return true;
	}

	if (IsA(node, Aggref)) {
		Aggref *agg = castNode(Aggref, node);
		if (pgducklake::IsDucklakeOnlyFunction(agg->aggfnoid))
			return true;
	}

	if (IsA(node, Query)) {
#if PG_VERSION_NUM >= 160000
		return query_tree_walker((Query *)node, QueryReferencesDucklakeOnlyFunc, context, 0);
#else
		return query_tree_walker((Query *)node, (bool (*)())((void *)QueryReferencesDucklakeOnlyFunc), context, 0);
#endif
	}

#if PG_VERSION_NUM >= 160000
	return expression_tree_walker(node, QueryReferencesDucklakeOnlyFunc, context);
#else
	return expression_tree_walker(node, (bool (*)())((void *)QueryReferencesDucklakeOnlyFunc), context);
#endif
}

static bool
FindSystemColumn(Node *node, void *context) {
	if (node == NULL)
		return false;

	if (IsA(node, Var) && castNode(Var, node)->varattno < 0) {
		*(Var **)context = castNode(Var, node);
		return true;
	}

	if (IsA(node, Query)) {
#if PG_VERSION_NUM >= 160000
		return query_tree_walker((Query *)node, FindSystemColumn, context, 0);
#else
		return query_tree_walker((Query *)node, (bool (*)())((void *)FindSystemColumn), context, 0);
#endif
	}

#if PG_VERSION_NUM >= 160000
	return expression_tree_walker(node, FindSystemColumn, context);
#else
	return expression_tree_walker(node, (bool (*)())((void *)FindSystemColumn), context);
#endif
}

static void
RejectSystemColumns(Query *parse) {
	Var *sys_var = NULL;
	if (FindSystemColumn((Node *)parse, &sys_var))
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("system column \"%s\" is not supported in queries on DuckLake tables",
		                       NameStr(SystemAttributeDefinition(sys_var->varattno)->attname))));
}

/* DuckDB has no system columns: plain SELECT outputs of DuckLake tables' system
 * columns are computed by a Result node above the DuckDB scan (NULL, or the
 * relation OID for tableoid); any other use is rejected. */
static PlannedStmt *
PlanDuckDBQuery(Query *parse, int cursor_options) {
	List *pg_outputs = NIL;
	bool has_pg_outputs = false;

	if (parse->commandType == CMD_SELECT) {
		foreach_node(TargetEntry, tle, parse->targetList) {
			if (tle->resjunk)
				continue;

			Expr *pg_output = NULL;
			Var *var = IsA(tle->expr, Var) ? castNode(Var, tle->expr) : NULL;
			RangeTblEntry *rte = var ? rt_fetch(var->varno, parse->rtable) : NULL;
			if (var && var->varattno < 0 && tle->ressortgroupref == 0 && rte->rtekind == RTE_RELATION &&
			    pgddb::TableAmGetName(rte->relid) != nullptr) {
				if (var->varattno == TableOidAttributeNumber)
					pg_output = (Expr *)makeConst(OIDOID, -1, InvalidOid, sizeof(Oid), ObjectIdGetDatum(rte->relid),
					                              false, true);
				else
					pg_output = (Expr *)makeNullConst(var->vartype, var->vartypmod, var->varcollid);
				tle->expr = (Expr *)makeNullConst(INT4OID, -1, InvalidOid);
				has_pg_outputs = true;
			}
			pg_outputs = lappend(pg_outputs, pg_output);
		}
	}

	RejectSystemColumns(parse);

	PlannedStmt *stmt = pgddb::PlanNode(parse, cursor_options, /*throw_error=*/true);
	if (!has_pg_outputs)
		return stmt;

	Plan *duckdb_plan = stmt->planTree;
	List *tlist = NIL;
	int i = 0;
	foreach_node(TargetEntry, duckdb_tle, duckdb_plan->targetlist) {
		Expr *expr = (Expr *)list_nth(pg_outputs, i);
		if (expr == NULL) {
			Var *var = (Var *)copyObjectImpl(duckdb_tle->expr);
			var->varno = OUTER_VAR;
			var->varattno = i + 1;
			expr = (Expr *)var;
		}
		tlist = lappend(tlist, makeTargetEntry(expr, i + 1, duckdb_tle->resname, false));
		i++;
	}

	Result *result = makeNode(Result);
	result->plan.targetlist = tlist;
	result->plan.lefttree = duckdb_plan;
	stmt->planTree = (Plan *)result;
	return stmt;
}

static PlannedStmt *
#if PG_VERSION_NUM >= 190000
DucklakePlannerHook(Query *parse, const char *query_string, int cursor_options, ParamListInfo bound_params,
                    ExplainState *es) {
#else
DucklakePlannerHook(Query *parse, const char *query_string, int cursor_options, ParamListInfo bound_params) {
#endif
	/* This must precede every native/fallback gate. DuckDB plans do not retain
	 * PostgreSQL permission metadata and neither writer runs PostgreSQL-only
	 * triggers, rules, or RLS policies. */
	bool is_ducklake_insert = pgducklake::CheckDucklakeInsertSafety(parse);

	/* An INSERT into a table with a volatile buffer becomes an INSERT into a heap table. */
	Oid volatile_relid = is_ducklake_insert ? pgducklake::RewriteVolatileInsert(parse) : InvalidOid;
	if (OidIsValid(volatile_relid)) {
#if PG_VERSION_NUM >= 190000
		PlannedStmt *stmt = DucklakePlannerHook(parse, query_string, cursor_options, bound_params, es);
#else
		PlannedStmt *stmt = DucklakePlannerHook(parse, query_string, cursor_options, bound_params);
#endif
		stmt->relationOids = lappend_oid(stmt->relationOids, volatile_relid);
		return stmt;
	}

	if (pgducklake::enable_direct_insert) {
		PlannedStmt *direct_insert_plan = pgducklake::TryCreateDirectInsertPlan(parse);
		if (direct_insert_plan)
			return direct_insert_plan;
	}

	if (is_ducklake_insert)
		pgducklake::RejectParameterizedUnnestFallback(parse);

	/* Pure PG catalog rewrites -- no DuckDB needed, must run before init */
	parse = RewriteVariantOperators(parse);
	parse = RewriteRegclassFunctions(parse);

	if (pgducklake::DuckDBManager::IsInitialized() || !pgducklake::backend_duckdb) {
		/* ATTACH databases for any ducklake FDW tables before planning. */
		pgducklake::RegisterForeignTablesInQuery(parse);
	}

	/* Any ducklake-AM table or ducklake-only function routes the whole
	 * query to DuckDB via libpgddb's CustomScan. */
	bool refs_ducklake_only_func = QueryReferencesDucklakeOnlyFunc((Node *)parse, NULL);
	pgducklake::SetForceScanTransaction(refs_ducklake_only_func);
	if (QueryReferencesRegisteredTableAm((Node *)parse, NULL) || refs_ducklake_only_func ||
	    pgducklake::QueryReferencesDucklakeForeignTable(parse)) {
		if (parse->commandType != CMD_SELECT &&
		    pgddb::IsPostgresTable(rt_fetch(parse->resultRelation, parse->rtable)->relid))
			pgddb::IsAllowedPostgresInsert(parse, /*throw_error=*/true);
		if (parse->commandType != CMD_SELECT) {
			RejectSystemColumns(parse);
			PlannedStmt *volatile_plan = pgducklake::PlanVolatileDml(parse, query_string, cursor_options, bound_params,
			                                                         !refs_ducklake_only_func);
			if (volatile_plan)
				return volatile_plan;
		}
		return PlanDuckDBQuery(parse, cursor_options);
	}

#if PG_VERSION_NUM >= 190000
	return prev_planner_hook(parse, query_string, cursor_options, bound_params, es);
#else
	return prev_planner_hook(parse, query_string, cursor_options, bound_params);
#endif
}

static Query *
FindDucklakeInsertQuery(Plan *plan, bool *is_native) {
	if (!plan)
		return NULL;

	if (IsA(plan, CustomScan)) {
		CustomScan *scan = castNode(CustomScan, plan);
		if (scan->methods && strcmp(scan->methods->CustomName, "DuckLakeDirectInsert") == 0) {
			Node *query = (Node *)llast(scan->custom_private);
			if (query && IsA(query, Query)) {
				*is_native = true;
				return castNode(Query, query);
			}
		}
		if (scan->methods == &pgddb::scan_methods && scan->custom_private != NIL) {
			Node *query = (Node *)linitial(scan->custom_private);
			if (query && IsA(query, Query) && castNode(Query, query)->commandType == CMD_INSERT) {
				*is_native = false;
				return castNode(Query, query);
			}
		}
		ListCell *lc;
		foreach (lc, scan->custom_plans) {
			Query *query = FindDucklakeInsertQuery((Plan *)lfirst(lc), is_native);
			if (query)
				return query;
		}
	}

	Query *query = FindDucklakeInsertQuery(outerPlan(plan), is_native);
	if (query)
		return query;
	return FindDucklakeInsertQuery(innerPlan(plan), is_native);
}

static void
DucklakeExecutorStartHook(QueryDesc *query_desc, int eflags) {
	bool is_native = false;
	Query *query = FindDucklakeInsertQuery(query_desc->plannedstmt->planTree, &is_native);
	if (query) {
		/* Repeat against the current role and relcache state. Cached DuckDB and
		 * native plans otherwise bypass changes made after planning. */
		pgducklake::CheckDucklakeInsertSafety(query);

		if (is_native && (!pgducklake::enable_direct_insert || IsTransactionBlock() || IsolationUsesXactSnapshot())) {
			pgducklake::RejectParameterizedUnnestFallback(query);
			PlannedStmt *fallback = pgddb::PlanNode((Query *)copyObjectImpl(query), CURSOR_OPT_PARALLEL_OK, true);
			if (!fallback)
				ereport(ERROR,
				        (errcode(ERRCODE_INTERNAL_ERROR), errmsg("could not create DuckDB INSERT fallback plan")));
			query_desc->plannedstmt = fallback;
		}
	}

	prev_executor_start_hook(query_desc, eflags);
}

bool
IsCommitUtilityStmt(PlannedStmt *pstmt) {
	if (!pstmt || !pstmt->utilityStmt || !IsA(pstmt->utilityStmt, TransactionStmt))
		return false;

	auto *stmt = castNode(TransactionStmt, pstmt->utilityStmt);
	return stmt->kind == TRANS_STMT_COMMIT;
}

void
ForceDuckDBCommitOnExplicitCommit() {
	auto *connection = pgducklake::DuckDBManager::Get().GetConnectionUnsafe();
	if (!connection || !connection->context->transaction.HasActiveTransaction())
		return;
	try {
		pgducklake::DuckDBQueryOrThrow("COMMIT");
	} catch (const std::exception &e) {
		auto error = pgducklake::DuckDBErrorMessage(e);
		// Conflict messages name the object by a catalog id that is meaningless to users.
		const std::string index_prefix = " with index \"";
		auto index_start = error.find(index_prefix);
		if (index_start != std::string::npos) {
			auto index_end = error.find('"', index_start + index_prefix.size());
			if (index_end != std::string::npos)
				error.erase(index_start, index_end + 1 - index_start);
		}
		ereport(ERROR, (errmsg("pg_ducklake commit hook failed to commit DuckDB: %s", error.c_str())));
	}
}

bool
IsDropDucklakeExtensionStmt(PlannedStmt *pstmt) {
	if (!pstmt || !pstmt->utilityStmt || !IsA(pstmt->utilityStmt, DropStmt))
		return false;

	auto *drop = castNode(DropStmt, pstmt->utilityStmt);
	if (drop->removeType != OBJECT_EXTENSION)
		return false;

	ListCell *lc;
	foreach (lc, drop->objects) {
		char *extname = strVal(lfirst(lc));
		if (strcmp(extname, PGDUCKLAKE_PG_EXTENSION) == 0)
			return true;
	}
	return false;
}

/* CREATE VIEW over a duckdb_row-returning function would store a single
 * duckdb_row column, losing the schema. Plan the body via DuckDB to learn
 * the real columns and rewrite it to typed subscripts over duckdb_query(). */
static void
RewriteDuckdbRowViewStmt(ViewStmt *stmt, PlannedStmt *pstmt, const char *query_string) {
	if (!stmt || !stmt->query)
		return;

	Oid duckdb_row_oid = pgducklake::DuckdbRowOid();
	if (!OidIsValid(duckdb_row_oid))
		return;

	/* Analyze a copy: parse analysis rewrites the raw tree in place (JoinExpr
	 * larg/rarg, SubLink->subselect), which would corrupt stmt->query for
	 * DefineView's own analysis when we don't rewrite the view ourselves. */
	RawStmt *rawstmt = makeNode(RawStmt);
	rawstmt->stmt = (Node *)copyObjectImpl(stmt->query);
	rawstmt->stmt_location = pstmt->stmt_location;
	rawstmt->stmt_len = pstmt->stmt_len;
#if PG_VERSION_NUM >= 150000
	Query *viewParse = parse_analyze_fixedparams(rawstmt, query_string, NULL, 0, NULL);
#else
	Query *viewParse = parse_analyze(rawstmt, query_string, NULL, 0, NULL);
#endif

	if (!IsA(viewParse, Query) || viewParse->commandType != CMD_SELECT)
		return;

	// Only a single duckdb_row target column, i.e. `SELECT * FROM <duckdb-only-fn>`.
	if (list_length(viewParse->targetList) != 1)
		return;
	TargetEntry *tle = linitial_node(TargetEntry, viewParse->targetList);
	if (exprType((Node *)tle->expr) != duckdb_row_oid)
		return;

	Plan *plan = nullptr;
	PG_TRY();
	{
		plan =
		    pgddb::PlanNode((Query *)copyObjectImpl(viewParse), CURSOR_OPT_PARALLEL_OK, /*throw_error=*/true)->planTree;
	}
	PG_CATCH();
	{
		// Surface plan errors (e.g. bad snapshot version) as CREATE VIEW errors.
		PG_RE_THROW();
	}
	PG_END_TRY();

	if (!plan)
		return;

	CustomScan *custom_scan = castNode(CustomScan, plan);
	if (list_length(custom_scan->custom_scan_tlist) == 0)
		return;

	char *duckdb_query_string = pgddb_get_querydef((Query *)copyObjectImpl(viewParse));

	StringInfo buf = makeStringInfo();
	appendStringInfoString(buf, "SELECT ");
	bool first = true;
	foreach_node(TargetEntry, plan_tle, custom_scan->custom_scan_tlist) {
		if (!first)
			appendStringInfoString(buf, ", ");
		first = false;
		Oid coltype = exprType((Node *)plan_tle->expr);
		int32 coltypmod = exprTypmod((Node *)plan_tle->expr);
		appendStringInfo(buf, "r[%s]::%s AS %s", quote_literal_cstr(plan_tle->resname),
		                 format_type_with_typemod(coltype, coltypmod), quote_identifier(plan_tle->resname));
	}
	appendStringInfo(buf, " FROM ducklake.query(%s) r", quote_literal_cstr(duckdb_query_string));

	List *parsetree_list = pg_parse_query(buf->data);
	if (list_length(parsetree_list) != 1)
		return;
	RawStmt *new_raw = linitial_node(RawStmt, parsetree_list);

	MemoryContext query_context = GetMemoryChunkContext(stmt->query);
	MemoryContext oldcontext = MemoryContextSwitchTo(query_context);
	stmt->query = (Node *)copyObjectImpl(new_raw->stmt);
	MemoryContextSwitchTo(oldcontext);
}

static void
DucklakeUtilityHook(PlannedStmt *pstmt, const char *query_string, bool read_only_tree, ProcessUtilityContext context,
                    ParamListInfo params, struct QueryEnvironment *query_env, DestReceiver *dest, QueryCompletion *qc) {
	if (IsCommitUtilityStmt(pstmt) && pgducklake::DuckDBManager::IsInitialized()) {
		elog(DEBUG1, "pg_ducklake utility hook caught COMMIT");
		ForceDuckDBCommitOnExplicitCommit();
	}
	if (IsCommitUtilityStmt(pstmt) && pgducklake::WorkerTransactionOpen()) {
		try {
			pgducklake::CommitWorkerTransaction();
		} catch (const std::exception &e) {
			ereport(ERROR, (errmsg("pg_ducklake commit hook failed to commit DuckDB: %s",
			                       pgducklake::DuckDBErrorMessage(e).c_str())));
		}
	}

	Node *parsetree = pstmt->utilityStmt;

	if (IsA(parsetree, ViewStmt)) {
		RewriteDuckdbRowViewStmt(castNode(ViewStmt, parsetree), pstmt, query_string);
	}

	if (IsA(parsetree, CallStmt)) {
		CallStmt *call = castNode(CallStmt, parsetree);
		if (call->funcexpr && pgducklake::IsDucklakeOnlyFunction(call->funcexpr->funcid)) {
			// DuckDBQueryOrThrow needs an active snapshot; the utility hook
			// fires before any planner pass, so push one for the call.
			std::string query = pgducklake::Ruleutils::get_calldef(call);
			elog(DEBUG2, "[PGDuckLake] Executing CALL: %s", query.c_str());
			PushActiveSnapshot(GetTransactionSnapshot());
			try {
				pgducklake::DuckDBQueryOrThrow(query);
			} catch (const std::exception &e) {
				PopActiveSnapshot();
				ereport(ERROR,
				        (errcode(ERRCODE_INTERNAL_ERROR), errmsg("%s", pgducklake::DuckDBErrorMessage(e).c_str())));
			}
			PopActiveSnapshot();
			if (qc)
				SetQueryCompletion(qc, CMDTAG_CALL, 0);
			return;
		}
	}

	if (IsA(parsetree, AlterTableStmt) && pgducklake::AlterVolatileBufferOption(castNode(AlterTableStmt, parsetree))) {
		if (qc)
			SetQueryCompletion(qc, CMDTAG_ALTER_TABLE, 0);
		return;
	}

	if (IsA(parsetree, CopyStmt) && castNode(CopyStmt, parsetree)->is_from) {
		PlannedStmt *copy_pstmt = read_only_tree ? (PlannedStmt *)copyObjectImpl(pstmt) : pstmt;
		if (pgducklake::RewriteVolatileCopyFrom(castNode(CopyStmt, copy_pstmt->utilityStmt))) {
			prev_process_utility_hook(copy_pstmt, query_string, false, context, params, query_env, dest, qc);
			return;
		}
	}

	/* COPY <ducklake_table> FROM STDIN -- handle before pg_duckdb rejects it */
	if (IsA(parsetree, CopyStmt)) {
		CopyStmt *copy_stmt = castNode(CopyStmt, parsetree);
		if (copy_stmt->is_from && copy_stmt->filename == NULL && copy_stmt->relation) {
			Relation rel = table_openrv(copy_stmt->relation, AccessShareLock);
			Oid am_oid = rel->rd_rel->relam;
			table_close(rel, AccessShareLock);
			static Oid ducklake_am_oid = InvalidOid;
			if (!OidIsValid(ducklake_am_oid))
				ducklake_am_oid = get_am_oid("ducklake", true);
			if (OidIsValid(ducklake_am_oid) && am_oid == ducklake_am_oid) {
				uint64 processed = pgducklake::DucklakeCopyFromStdin(copy_stmt, query_string);
				if (qc)
					SetQueryCompletion(qc, CMDTAG_COPY, processed);
				return;
			}
		}
	}

	if (IsA(parsetree, IndexStmt)) {
		IndexStmt *idx = castNode(IndexStmt, parsetree);
		if (idx->accessMethod && strcmp(idx->accessMethod, PGDUCKLAKE_SORTED_AM) == 0) {
			// Validate + deparse before PG creates the catalog index, then apply the sort to DuckDB.
			std::string query = pgducklake::Ruleutils::get_create_sorted_index_def(idx);
			prev_process_utility_hook(pstmt, query_string, read_only_tree, context, params, query_env, dest, qc);
			pgducklake::ApplyCreateSortedIndex(query);
			return;
		}
	}

	/* DROP INDEX on ducklake_sorted indexes -- collect before drop */
	std::vector<pgducklake::SortedIndexDrop> sorted_drops;
	if (IsA(parsetree, DropStmt))
		sorted_drops = pgducklake::FindSortedIndexDrops(castNode(DropStmt, parsetree));

	bool dropping_extension = IsDropDucklakeExtensionStmt(pstmt);

	/* CREATE TABLE ... USING ducklake WITH (ducklake.*) -- strip the
	 * ducklake.* DefElems before standard_ProcessUtility validates the
	 * remaining options. The create-table event trigger drains the stash.
	 *
	 * PostgreSQL's CTAS path also passes its Query directly to the planner,
	 * which destructively consumes subquery RTEs. Keep an untouched query for
	 * the event trigger and let PostgreSQL plan a copy. */
	bool stripped_ducklake_options = false;
	Query *preserved_ctas_query = NULL;
	if (IsA(parsetree, CreateStmt) || IsA(parsetree, CreateTableAsStmt)) {
		List **options_ref = NULL;
		const char *access_method = NULL;
		if (IsA(parsetree, CreateStmt)) {
			CreateStmt *stmt = castNode(CreateStmt, parsetree);
			access_method = stmt->accessMethod;
			options_ref = &stmt->options;
		} else {
			CreateTableAsStmt *cstmt = castNode(CreateTableAsStmt, parsetree);
			if (cstmt->into) {
				access_method = cstmt->into->accessMethod;
				options_ref = &cstmt->into->options;
			}
		}

		if (access_method && strcmp(access_method, "ducklake") == 0) {
			bool is_ctas = IsA(parsetree, CreateTableAsStmt);
			bool has_ducklake_options = options_ref && *options_ref != NIL;

			/* If the parsetree is shared, copy pstmt before rewriting either
			 * the options list or the CTAS query pointer. */
			if (read_only_tree && (is_ctas || has_ducklake_options)) {
				/* Use copyObjectImpl directly: the copyObject macro uses typeof
				 * which expands poorly under our C++ build flags. */
				pstmt = (PlannedStmt *)copyObjectImpl(pstmt);
				parsetree = pstmt->utilityStmt;
				if (IsA(parsetree, CreateStmt))
					options_ref = &castNode(CreateStmt, parsetree)->options;
				else
					options_ref = &castNode(CreateTableAsStmt, parsetree)->into->options;
				read_only_tree = false;
			}

			Node *ctas_query_copy = NULL;
			if (is_ctas) {
				CreateTableAsStmt *cstmt = castNode(CreateTableAsStmt, parsetree);
				if (!IsA(cstmt->query, Query))
					elog(ERROR, "expected analyzed Query in DuckLake CTAS");
				preserved_ctas_query = castNode(Query, cstmt->query);
				ctas_query_copy = (Node *)copyObjectImpl(preserved_ctas_query);
			}

			if (options_ref && *options_ref != NIL)
				stripped_ducklake_options = pgducklake::StripDucklakeCreateOptions(options_ref);

			if (is_ctas) {
				castNode(CreateTableAsStmt, parsetree)->query = ctas_query_copy;
				pgducklake::PushPendingCtasQuery(preserved_ctas_query);
			}
		}
	}

	PG_TRY();
	{
		prev_process_utility_hook(pstmt, query_string, read_only_tree, context, params, query_env, dest, qc);
	}
	PG_CATCH();
	{
		if (stripped_ducklake_options)
			pgducklake::ClearPendingCreateOptions();
		if (preserved_ctas_query) {
			pgducklake::RemovePendingCtasQuery(preserved_ctas_query);
			castNode(CreateTableAsStmt, parsetree)->query = (Node *)preserved_ctas_query;
		}
		PG_RE_THROW();
	}
	PG_END_TRY();

	if (preserved_ctas_query) {
		pgducklake::RemovePendingCtasQuery(preserved_ctas_query);
		castNode(CreateTableAsStmt, parsetree)->query = (Node *)preserved_ctas_query;
	}

	pgducklake::HandleDropSortedIndex(sorted_drops);

	// Detach the catalog so a subsequent CREATE EXTENSION can attach a fresh one. Only when this
	// process already runs DuckDB: otherwise there is nothing attached, and detaching would first
	// create the instance and ATTACH the catalog this very statement just dropped, which fails with
	// "EnsureSnapshotTrigger failed" and aborts the DROP EXTENSION.
	if (dropping_extension) {
		if (pgducklake::DuckDBManager::IsInitialized())
			ducklake_detach_catalog();
		InvalidateVariantCaches();
	}
}

} // namespace

namespace pgducklake {

bool
QueryReferencesDucklakeOnlyFunc(const Query *query) {
	return ::QueryReferencesDucklakeOnlyFunc((Node *)query, NULL);
}

void
InitHooks() {
	// Install planner hook after pg_duckdb (LIFO: our hook runs first).
	prev_planner_hook = planner_hook ? planner_hook : standard_planner;
	planner_hook = DucklakePlannerHook;

	prev_executor_start_hook = ExecutorStart_hook ? ExecutorStart_hook : standard_ExecutorStart;
	ExecutorStart_hook = DucklakeExecutorStartHook;

	// Chain ProcessUtility so we can observe COMMIT utility statements.
	prev_process_utility_hook = ProcessUtility_hook ? ProcessUtility_hook : standard_ProcessUtility;
	ProcessUtility_hook = DucklakeUtilityHook;
}

} // namespace pgducklake
