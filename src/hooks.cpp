#include "pgducklake/catalog/create_options.hpp"
#include "pgducklake/catalog/ducklake_fdw.hpp"
#include "pgducklake/catalog/ducklake_table.hpp"
#include "pgducklake/catalog/functions.hpp"
#include "pgducklake/catalog/sorted_by.hpp"
#include "pgducklake/constants.hpp"
#include "pgducklake/guc.hpp"
#include "pgducklake/planner/ddl_ruleutils.hpp"
#include "pgducklake/planner/planner.hpp"
#include "pgducklake/types/ducklake_types.hpp"
#include "pgducklake/worker/duckdb_manager.hpp"
#include "pgducklake/worker/duckdb_worker.hpp"
#include "pgducklake/write/volatile_buffer.hpp"

#include <string>

extern "C" {
#include "postgres.h"

#include "access/relation.h"
#include "access/table.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "catalog/heap.h"
#include "catalog/namespace.h"
#include "catalog/pg_type.h"
#include "commands/defrem.h"
#include "commands/prepare.h"
#include "executor/executor.h"
#include "miscadmin.h"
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
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"

#include "pgducklake/planner/ruleutils.h"
}

#include "pgducklake/pg/cpp_wrapper.hpp"
#include "pgducklake/planner/custom_scan.hpp"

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
#if PG_VERSION_NUM >= 190000
InvalidateVariantCaches(Datum, SysCacheIdentifier, uint32) {
#else
InvalidateVariantCaches(Datum, int, uint32) {
#endif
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

	Relation rel = relation_open(relid, AccessShareLock);
	bool is_ducklake = pgducklake::IsDucklakeRelation(rel);
	relation_close(rel, AccessShareLock);

	if (!is_ducklake)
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

/* True if any RTE's relation is on the ducklake table AM. */
static bool
QueryReferencesDucklakeTable(Node *node, void *context) {
	if (node == NULL)
		return false;

	if (IsA(node, Query)) {
		Query *q = (Query *)node;
		foreach_node(RangeTblEntry, rte, q->rtable) {
			if (rte->relid == InvalidOid)
				continue;
			if (pgducklake::IsDucklakeRelation(rte->relid))
				return true;
		}
#if PG_VERSION_NUM >= 160000
		return query_tree_walker(q, QueryReferencesDucklakeTable, context, 0);
#else
		return query_tree_walker(q, (bool (*)())((void *)QueryReferencesDucklakeTable), context, 0);
#endif
	}

#if PG_VERSION_NUM >= 160000
	return expression_tree_walker(node, QueryReferencesDucklakeTable, context);
#else
	return expression_tree_walker(node, (bool (*)())((void *)QueryReferencesDucklakeTable), context);
#endif
}

} // namespace

bool
pgducklake::QueryReferencesDucklakeOnlyFunc(Node *node, void *context) {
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

namespace {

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
			    pgducklake::IsDucklakeRelation(rte->relid)) {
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

	PlannedStmt *stmt = pgducklake::PlanNode(parse, cursor_options, /*throw_error=*/true);
	if (!has_pg_outputs)
		return stmt;

	Plan *duckdb_plan = stmt->planTree;
	List *tlist = NIL;
	int i = 0;
	foreach_node(TargetEntry, duckdb_tle, duckdb_plan->targetlist) {
		Expr *expr = (Expr *)list_nth(pg_outputs, i);
		if (expr == NULL) {
			Node *duckdb_expr = (Node *)duckdb_tle->expr;
			expr = (Expr *)makeVar(OUTER_VAR, i + 1, exprType(duckdb_expr), exprTypmod(duckdb_expr),
			                       exprCollation(duckdb_expr), 0);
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

static void CheckQueryPermissionsAndRls(Query *query, bool skip_result_relation);

static bool
CheckNestedQueryWalker(Node *node, void *unused) {
	if (node == NULL)
		return false;

	if (IsA(node, Query)) {
		CheckQueryPermissionsAndRls(castNode(Query, node), false);
		return false;
	}

#if PG_VERSION_NUM >= 160000
	return expression_tree_walker(node, CheckNestedQueryWalker, unused);
#else
	return expression_tree_walker(node, (bool (*)())((void *)CheckNestedQueryWalker), unused);
#endif
}

static void
CheckQueryPermissionsAndRls(Query *query, bool skip_result_relation) {
	/* Permission metadata is local to each Query level until the standard
	 * planner flattens it. DuckDB bypasses that planner, so check every level. */
#if PG_VERSION_NUM >= 160000
	ExecCheckPermissions(query->rtable, query->rteperminfos, true);
#else
	ExecCheckRTPerms(query->rtable, true);
#endif

	int rtindex = 0;
	ListCell *lc;
	foreach (lc, query->rtable) {
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
		rtindex++;
		if (rte->rtekind != RTE_RELATION || (skip_result_relation && rtindex == query->resultRelation))
			continue;

		Relation rel = relation_open(rte->relid, AccessShareLock);
		bool has_rls = rel->rd_rel->relrowsecurity;
		relation_close(rel, AccessShareLock);
		if (has_rls)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			                errmsg("row-level security is not supported for relations read by DuckLake INSERT")));
	}

#if PG_VERSION_NUM >= 160000
	query_tree_walker(query, CheckNestedQueryWalker, NULL, 0);
#else
	query_tree_walker(query, (bool (*)())((void *)CheckNestedQueryWalker), NULL, 0);
#endif
}

/*
 * True for an INSERT into a DuckLake table, after enforcing PostgreSQL permissions on every query level and
 * rejecting what DuckDB cannot preserve.
 */
static bool
CheckDucklakeInsertSafety(Query *parse) {
	if (parse->commandType != CMD_INSERT || parse->resultRelation == 0 ||
	    list_length(parse->rtable) < parse->resultRelation) {
		return false;
	}

	RangeTblEntry *target_rte = (RangeTblEntry *)list_nth(parse->rtable, parse->resultRelation - 1);
	if (target_rte->rtekind != RTE_RELATION) {
		return false;
	}

	Relation target_rel = relation_open(target_rte->relid, AccessShareLock);
	if (!pgducklake::IsDucklakeRelation(target_rel)) {
		relation_close(target_rel, AccessShareLock);
		return false;
	}

	/* DuckDB plans discard PostgreSQL's permission metadata. Repeated from ExecutorStart for cached plans. */
	CheckQueryPermissionsAndRls(parse, true);

	if (target_rel->trigdesc != NULL || target_rel->rd_rules != NULL || target_rel->rd_rel->relrowsecurity) {
		relation_close(target_rel, AccessShareLock);
		ereport(ERROR,
		        (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		         errmsg("PostgreSQL triggers, rules, and row-level security are not supported for DuckLake INSERT")));
	}

	relation_close(target_rel, AccessShareLock);
	return true;
}

static PlannedStmt *
#if PG_VERSION_NUM >= 190000
DucklakePlannerHook(Query *parse, const char *query_string, int cursor_options, ParamListInfo bound_params,
                    ExplainState *es) {
#else
DucklakePlannerHook(Query *parse, const char *query_string, int cursor_options, ParamListInfo bound_params) {
#endif
	/* DuckDB plans do not retain PostgreSQL permission metadata, and DuckDB runs no
	 * PostgreSQL triggers, rules, or RLS policies. */
	bool is_ducklake_insert = CheckDucklakeInsertSafety(parse);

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

	parse = RewriteVariantOperators(parse);
	parse = RewriteRegclassFunctions(parse);

	/* ATTACH databases for any ducklake FDW tables before planning. */
	pgducklake::RegisterForeignTablesInQuery(parse);

	/* Any ducklake-AM table or ducklake-only function routes the whole
	 * query to DuckDB via the CustomScan. */
	bool refs_ducklake_only_func = pgducklake::QueryReferencesDucklakeOnlyFunc((Node *)parse, NULL);
	if (QueryReferencesDucklakeTable((Node *)parse, NULL) || refs_ducklake_only_func ||
	    pgducklake::QueryReferencesDucklakeForeignTable(parse)) {
		if (parse->commandType != CMD_SELECT &&
		    pgducklake::IsPostgresTable(rt_fetch(parse->resultRelation, parse->rtable)->relid)) {
			bool throw_error = true;
			InvokeCPPFunc(pgducklake::IsAllowedPostgresInsert, parse, throw_error);
		}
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
FindDucklakeInsertQuery(Plan *plan) {
	if (!plan)
		return NULL;

	if (IsA(plan, CustomScan)) {
		CustomScan *scan = castNode(CustomScan, plan);
		if (scan->methods == &pgducklake::scan_methods && scan->custom_private != NIL) {
			Node *query = (Node *)linitial(scan->custom_private);
			if (query && IsA(query, Query) && castNode(Query, query)->commandType == CMD_INSERT)
				return castNode(Query, query);
		}
		ListCell *lc;
		foreach (lc, scan->custom_plans) {
			Query *query = FindDucklakeInsertQuery((Plan *)lfirst(lc));
			if (query)
				return query;
		}
	}

	Query *query = FindDucklakeInsertQuery(outerPlan(plan));
	if (query)
		return query;
	return FindDucklakeInsertQuery(innerPlan(plan));
}

static void
DucklakeExecutorStartHook(QueryDesc *query_desc, int eflags) {
	/* Repeat against the current role and relcache state, which a cached plan predates. */
	Query *query = FindDucklakeInsertQuery(query_desc->plannedstmt->planTree);
	if (query)
		CheckDucklakeInsertSafety(query);

	prev_executor_start_hook(query_desc, eflags);
}

bool
IsCommitUtilityStmt(PlannedStmt *pstmt) {
	if (!pstmt || !pstmt->utilityStmt || !IsA(pstmt->utilityStmt, TransactionStmt))
		return false;

	auto *stmt = castNode(TransactionStmt, pstmt->utilityStmt);
	return stmt->kind == TRANS_STMT_COMMIT;
}

/* `access_method` is the USING clause of a relation with storage; without one PostgreSQL uses the default. */
static bool
IsDucklakeAccessMethod(const char *access_method) {
	return strcmp(access_method ? access_method : default_table_access_method, PGDUCKLAKE_TABLE_AM) == 0;
}

/* Whether DefineRelation gives the new table the ducklake access method. */
static bool
CreatesDucklakeTable(CreateStmt *stmt) {
	if (stmt->accessMethod)
		return IsDucklakeAccessMethod(stmt->accessMethod);
#if PG_VERSION_NUM >= 170000
	/* A partition takes the access method of its parent, if that has one. */
	if (stmt->partbound) {
		Oid parent = RangeVarGetRelid(linitial_node(RangeVar, stmt->inhRelations), NoLock, true);
		Oid parent_am = OidIsValid(parent) ? get_rel_relam(parent) : InvalidOid;
		if (OidIsValid(parent_am))
			return parent_am == get_table_am_oid(PGDUCKLAKE_TABLE_AM, true);
	}
#endif
	/* A partitioned table has no storage. */
	return stmt->partspec == NULL && IsDucklakeAccessMethod(NULL);
}

/* Turns COPY rel [(columns)] TO into COPY (SELECT columns FROM rel) TO. */
static void
CopyRelationAsQuery(CopyStmt *stmt) {
	List *columns = stmt->attlist ? stmt->attlist : list_make1(makeNode(A_Star));
	SelectStmt *select = makeNode(SelectStmt);
	foreach_ptr(Node, name, columns) {
		ColumnRef *column = makeNode(ColumnRef);
		column->fields = list_make1(name);
		column->location = -1;
		ResTarget *target = makeNode(ResTarget);
		target->val = (Node *)column;
		target->location = -1;
		select->targetList = lappend(select->targetList, target);
	}
	select->fromClause = list_make1(stmt->relation);
	stmt->query = (Node *)select;
	stmt->relation = NULL;
	stmt->attlist = NIL;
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

	// A plan error (e.g. a bad snapshot version) fails the CREATE VIEW.
	Plan *plan = pgducklake::PlanNode((Query *)copyObjectImpl(viewParse), CURSOR_OPT_PARALLEL_OK, /*throw_error=*/true)
	                 ->planTree;
	if (!plan)
		return;

	CustomScan *custom_scan = castNode(CustomScan, plan);
	if (list_length(custom_scan->custom_scan_tlist) == 0)
		return;

	char *duckdb_query_string = pgducklake_get_querydef((Query *)copyObjectImpl(viewParse));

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

/*
 * A ducklake.row or ducklake.unresolved_type result column gets its actual type only when DuckDB plans the
 * query, but a prepared statement describes its result with the placeholder type, so EXECUTE can never work.
 */
static void
CheckPreparedStatementResultTypes(const char *name) {
	TupleDesc result_desc = FetchPreparedStatement(name, true)->plansource->resultDesc;
	if (!result_desc)
		return;

	for (int i = 0; i < result_desc->natts; i++) {
		Form_pg_attribute attr = TupleDescAttr(result_desc, i);
		if (attr->atttypid != pgducklake::DuckdbRowOid() && attr->atttypid != pgducklake::UnresolvedTypeOid())
			continue;

		char *column_name = pstrdup(NameStr(attr->attname));
		char *type_name = format_type_be(attr->atttypid);
		/* Prepared statements are not transactional, so it would stay around. */
		DropPreparedStatement(name, false);
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("prepared statements cannot return column \"%s\" of type %s", column_name, type_name),
		                errdetail("The actual type of such a column is only known when DuckDB executes the query."),
		                errhint("Cast the column to its actual type, e.g. r['column']::int, and list the columns of a "
		                        "DuckDB row instead of using *.")));
	}
}

static void
DucklakeUtilityHook(PlannedStmt *pstmt, const char *query_string, bool read_only_tree, ProcessUtilityContext context,
                    ParamListInfo params, struct QueryEnvironment *query_env, DestReceiver *dest, QueryCompletion *qc) {
	pgducklake::PrepareForeignUtility(pstmt, read_only_tree);

	if (IsCommitUtilityStmt(pstmt) && pgducklake::WorkerTransactionOpen()) {
		try {
			pgducklake::CommitWorkerTransaction();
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
			ereport(ERROR, (pgducklake::DuckDBErrorFields(e),
			                errmsg("pg_ducklake commit hook failed to commit DuckDB: %s", error.c_str())));
		}
	}

	Node *parsetree = pstmt->utilityStmt;

	if (IsA(parsetree, ViewStmt)) {
		RewriteDuckdbRowViewStmt(castNode(ViewStmt, parsetree), pstmt, query_string);
	}

	if (IsA(parsetree, CallStmt)) {
		CallStmt *call = castNode(CallStmt, parsetree);
		if (call->funcexpr && pgducklake::IsDucklakeOnlyFunction(call->funcexpr->funcid)) {
			// The worker's metadata requests need an active snapshot; the utility
			// hook fires before any planner pass, so push one for the call.
			std::string query = pgducklake::GetCallDef(call);
			elog(DEBUG2, "[PGDuckLake] Executing CALL: %s", query.c_str());
			PushActiveSnapshot(GetTransactionSnapshot());
			try {
				pgducklake::QueryInWorker(query);
			} catch (const std::exception &e) {
				PopActiveSnapshot();
				ereport(ERROR,
				        (pgducklake::DuckDBErrorFields(e), errmsg("%s", pgducklake::DuckDBErrorMessage(e).c_str())));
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

	if (IsA(parsetree, CopyStmt) && castNode(CopyStmt, parsetree)->relation) {
		CopyStmt *copy_stmt = castNode(CopyStmt, parsetree);
		Relation rel = table_openrv(copy_stmt->relation, AccessShareLock);
		bool is_ducklake = pgducklake::IsDucklakeRelation(rel);
		table_close(rel, AccessShareLock);
		/* COPY <ducklake_table> FROM would insert into the table access method, which stores no rows. */
		if (is_ducklake && copy_stmt->is_from) {
			ereport(ERROR,
			        (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			         errmsg("COPY FROM is not supported for DuckLake table \"%s\"", copy_stmt->relation->relname),
			         errhint("COPY into a temporary table and then run INSERT INTO %s SELECT ... FROM the temporary "
			                 "table. Tables created WITH (ducklake.volatile_buffer = true) accept COPY FROM directly.",
			                 quote_identifier(copy_stmt->relation->relname))));
		}
		/* COPY <ducklake_table> TO would scan the table access method, which holds no rows. */
		if (is_ducklake && !copy_stmt->is_from) {
			if (read_only_tree) {
				pstmt = (PlannedStmt *)copyObjectImpl(pstmt);
				parsetree = pstmt->utilityStmt;
				read_only_tree = false;
			}
			CopyRelationAsQuery(castNode(CopyStmt, parsetree));
		}
	}

	if (IsA(parsetree, IndexStmt)) {
		IndexStmt *idx = castNode(IndexStmt, parsetree);
		if (idx->accessMethod && strcmp(idx->accessMethod, PGDUCKLAKE_SORTED_AM) == 0) {
			// Validate + deparse before PG creates the catalog index, then apply the sort to DuckDB.
			std::string query = pgducklake::GetCreateSortedIndexDef(idx);
			prev_process_utility_hook(pstmt, query_string, read_only_tree, context, params, query_env, dest, qc);
			pgducklake::ApplyCreateSortedIndex(query);
			return;
		}
	}

	/* DROP INDEX on ducklake_sorted indexes -- collect before drop */
	std::vector<pgducklake::SortedIndexDrop> sorted_drops;
	if (IsA(parsetree, DropStmt))
		sorted_drops = pgducklake::FindSortedIndexDrops(castNode(DropStmt, parsetree));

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
		bool creates_ducklake_table = false;
		if (IsA(parsetree, CreateStmt)) {
			CreateStmt *stmt = castNode(CreateStmt, parsetree);
			creates_ducklake_table = CreatesDucklakeTable(stmt);
			options_ref = &stmt->options;
		} else {
			CreateTableAsStmt *cstmt = castNode(CreateTableAsStmt, parsetree);
			if (cstmt->into) {
				creates_ducklake_table = IsDucklakeAccessMethod(cstmt->into->accessMethod);
				options_ref = &cstmt->into->options;
			}
		}

		if (creates_ducklake_table) {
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
				/* Only CREATE TABLE [AS] fires the event trigger that creates and fills the table in DuckDB. */
				if (cstmt->into->viewQuery != NULL) {
					ereport(ERROR,
					        (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					         errmsg("materialized views are not supported with the ducklake access method"),
					         cstmt->into->accessMethod
					             ? 0
					             : errhint("default_table_access_method is set to ducklake, use CREATE MATERIALIZED "
					                       "VIEW ... USING heap to store the materialized view in Postgres.")));
				}
				if (cstmt->is_select_into) {
					ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					                errmsg("SELECT ... INTO is not supported for DuckLake tables"),
					                errhint("Use CREATE TABLE ... AS SELECT instead.")));
				}
				if (!IsA(cstmt->query, Query))
					elog(ERROR, "expected analyzed Query in DuckLake CTAS");
				preserved_ctas_query = castNode(Query, cstmt->query);
				/* The table is created and filled from the SELECT, which EXECUTE hides in a utility Query. */
				if (preserved_ctas_query->commandType == CMD_UTILITY &&
				    IsA(preserved_ctas_query->utilityStmt, ExecuteStmt)) {
					ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					                errmsg("CREATE TABLE ... AS EXECUTE is not supported for DuckLake tables"),
					                errhint("Use CREATE TABLE ... AS SELECT instead.")));
				}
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

	if (IsA(parsetree, PrepareStmt))
		CheckPreparedStatementResultTypes(castNode(PrepareStmt, parsetree)->name);
}

} // namespace

namespace pgducklake {

void
InitHooks() {
	/* pg_upgrade only restores catalog entries: nothing may be planned by or created in DuckDB. */
	if (IsBinaryUpgrade) {
		return;
	}

	// Install planner hook after pg_duckdb (LIFO: our hook runs first).
	prev_planner_hook = planner_hook ? planner_hook : standard_planner;
	planner_hook = DucklakePlannerHook;

	prev_executor_start_hook = ExecutorStart_hook ? ExecutorStart_hook : standard_ExecutorStart;
	ExecutorStart_hook = DucklakeExecutorStartHook;

	// Chain ProcessUtility so we can observe COMMIT utility statements.
	prev_process_utility_hook = ProcessUtility_hook ? ProcessUtility_hook : standard_ProcessUtility;
	ProcessUtility_hook = DucklakeUtilityHook;

	CacheRegisterSyscacheCallback(PROCOID, InvalidateVariantCaches, (Datum)0);
}

} // namespace pgducklake
