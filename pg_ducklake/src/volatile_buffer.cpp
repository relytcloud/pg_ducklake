#include "pgducklake/volatile_buffer.hpp"

#include "pgducklake/constants.hpp"
#include "pgducklake/duckdb_manager.hpp"
#include "pgducklake/duckdb_worker.hpp"
#include "pgducklake/ducklake_types.hpp"
#include "pgducklake/guc.hpp"

#include <string>
#include <vector>

#include "pgddb/pgddb_planner.hpp"

#include <duckdb/catalog/catalog.hpp>
#include <duckdb/common/string_util.hpp>
#include <duckdb/parser/keyword_helper.hpp>
#include <storage/ducklake_transaction.hpp>

extern "C" {
#include "postgres.h"

#include "access/genam.h"
#include "access/heapam.h"
#include "access/htup_details.h"
#include "access/table.h"
#include "access/xact.h"
#include "catalog/dependency.h"
#include "catalog/namespace.h"
#include "catalog/pg_class.h"
#include "catalog/pg_type.h"
#include "commands/defrem.h"
#include "commands/explain.h"
#if PG_VERSION_NUM >= 180000
#include "commands/explain_format.h"
#endif
#include "commands/sequence.h"
#include "executor/executor.h"
#include "executor/spi.h"
#include "miscadmin.h"
#include "nodes/extensible.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/optimizer.h"
#include "optimizer/planner.h"
#include "parser/parse_coerce.h"
#include "parser/parse_relation.h"
#include "parser/parsetree.h"
#include "rewrite/rewriteHandler.h"
#include "storage/bufmgr.h"
#include "storage/lmgr.h"
#include "tcop/dest.h"
#include "tcop/pquery.h"
#include "utils/acl.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/hsearch.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/ruleutils.h"
#include "utils/snapmgr.h"
#include "utils/tuplestore.h"

#include "pgddb/pgddb_ruleutils.h"
}

#include "pgddb/utility/cpp_wrapper.hpp"

namespace pgducklake {

namespace {

constexpr const char *kVidColumn = "__ducklake_vid";
constexpr const char *kRegistry = "volatile_buffer";

/* DuckLake virtual columns the read subquery passes through; NULL for buffered rows. */
constexpr const char *kVirtualColumns[] = {"rowid", "snapshot_id", "filename", "file_row_number", "file_index"};

/*
 * A DELETE finds its victims with a DuckDB SELECT over the target, which needs a
 * way to name each row. The read subquery exports the file row id and the
 * buffer row id under these system column names so the SELECT can reference
 * them as ordinary Vars of the target relation.
 */
constexpr AttrNumber kFileRowIdAttno = SelfItemPointerAttributeNumber; /* "ctid" */
constexpr AttrNumber kBufferVidAttno = TableOidAttributeNumber;        /* "tableoid" */

std::string
QualifiedBufferName(Oid relid) {
	return std::string(quote_qualified_identifier(PGDUCKLAKE_PG_SCHEMA, get_rel_name(relid)));
}

bool
HasNoBlocks(Oid relid) {
	Relation rel = table_open(relid, AccessShareLock);
	bool empty = RelationGetNumberOfBlocks(rel) == 0;
	table_close(rel, AccessShareLock);
	return empty;
}

void
SpiExec(const std::string &query, int expected) {
	int ret = SPI_exec(query.c_str(), 0);
	if (ret != expected)
		elog(ERROR, "SPI_exec failed: %s: %s", SPI_result_code_string(ret), query.c_str());
}

struct BufferState {
	int64 generation;
	int64 flushed_snapshot; /* DuckLake snapshot of the last flush, or -1 */
};

/*
 * Reads the latest committed state rather than the transaction snapshot's: a
 * flush truncates the generation it drained, which older snapshots also see.
 * Stable while the caller holds any lock on the table.
 */
BufferState
ReadBufferState(Oid relid) {
	Relation registry = table_open(get_relname_relid(kRegistry, DucklakeNamespaceOid()), AccessShareLock);
	Snapshot snapshot = RegisterSnapshot(GetLatestSnapshot());
	ScanKeyData key;
	ScanKeyInit(&key, 1, BTEqualStrategyNumber, F_OIDEQ, ObjectIdGetDatum(relid));
	SysScanDesc scan = systable_beginscan(registry, InvalidOid, false, snapshot, 1, &key);
	HeapTuple tuple = systable_getnext(scan);
	if (!HeapTupleIsValid(tuple))
		elog(ERROR, "volatile buffer of relation %u is not registered", relid);
	bool isnull;
	TupleDesc desc = RelationGetDescr(registry);
	BufferState state = {DatumGetInt64(heap_getattr(tuple, 2, desc, &isnull)),
	                     DatumGetInt64(heap_getattr(tuple, 3, desc, &isnull))};
	systable_endscan(scan);
	UnregisterSnapshot(snapshot);
	table_close(registry, AccessShareLock);
	return state;
}

int
ActiveSlot(Oid relid) {
	return ReadBufferState(relid).generation % 2;
}

/* The DuckLake snapshot this transaction reads, once its engine or the worker holds a transaction for it. */
bool
PinnedSnapshot(int64 *snapshot_id) {
	if (WorkerTransactionOpen()) {
		auto result = QueryInWorker("SELECT id FROM ducklake_current_snapshot('" PGDUCKLAKE_DUCKDB_CATALOG "')");
		*snapshot_id = result->Fetch()->GetValue(0, 0).GetValue<int64_t>();
		return true;
	}
	if (!DuckDBManager::IsInitialized())
		return false;
	auto *connection = DuckDBManager::Get().GetConnectionUnsafe();
	if (!connection || !connection->context->transaction.HasActiveTransaction())
		return false;
	auto &context = *connection->context;
	auto &catalog = duckdb::Catalog::GetCatalog(context, PGDUCKLAKE_DUCKDB_CATALOG);
	*snapshot_id = (int64)duckdb::DuckLakeTransaction::Get(context, catalog).GetSnapshot().snapshot_id;
	return true;
}

/*
 * A flush moves rows from the buffer into DuckLake, so a reader must pair the
 * buffer with a DuckLake snapshot at least as new as the last flush. Inside a
 * transaction block the DuckLake snapshot is pinned by the first statement and
 * can be older.
 */
void
CheckSnapshotCoversFlush_Cpp(Oid relid) {
	int64 snapshot_id;
	if (!PinnedSnapshot(&snapshot_id))
		return;

	int64 flushed = ReadBufferState(relid).flushed_snapshot;
	if (snapshot_id < flushed)
		ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
		                errmsg("could not serialize access to \"%s\": its volatile buffer was flushed after this "
		                       "transaction took its DuckLake snapshot",
		                       get_rel_name(relid)),
		                errhint("Retry the transaction.")));
}

bool
IsUserColumnName(Relation rel, const char *name) {
	TupleDesc desc = RelationGetDescr(rel);
	for (int i = 0; i < desc->natts; i++) {
		Form_pg_attribute attr = TupleDescAttr(desc, i);
		if (!attr->attisdropped && strcmp(NameStr(attr->attname), name) == 0)
			return true;
	}
	return false;
}

/*
 * pgddb_query_relation_hook: a table with a volatile buffer reads as its data
 * files minus tombstoned rows, plus the buffered rows of both generations.
 */
char *
VolatileQueryRelation(Oid relid) {
	VolatileBuffer buffer;
	if (!GetVolatileBuffer(relid, &buffer))
		return nullptr;

	InvokeCPPFunc(CheckSnapshotCoversFlush_Cpp, relid);

	StringInfoData columns;
	initStringInfo(&columns);
	StringInfoData file_extra;
	initStringInfo(&file_extra);
	StringInfoData buffer_extra;
	initStringInfo(&buffer_extra);

	Relation rel = table_open(relid, AccessShareLock);
	TupleDesc desc = RelationGetDescr(rel);
	for (int i = 0; i < desc->natts; i++) {
		Form_pg_attribute attr = TupleDescAttr(desc, i);
		if (attr->attisdropped)
			continue;
		appendStringInfo(&columns, "%s, ", quote_identifier(NameStr(attr->attname)));
	}
	for (const char *virtual_column : kVirtualColumns) {
		if (IsUserColumnName(rel, virtual_column))
			continue;
		appendStringInfo(&file_extra, ", %s", virtual_column);
		appendStringInfoString(&buffer_extra, ", NULL");
	}
	table_close(rel, AccessShareLock);

	StringInfoData buf;
	initStringInfo(&buf);
	appendStringInfo(&buf, "(SELECT %srowid AS ctid, NULL::BIGINT AS tableoid%s FROM %s", columns.data, file_extra.data,
	                 pgddb_relation_name(relid));
	const char *separator = " WHERE rowid NOT IN (";
	for (Oid delete_relid : buffer.delete_relid) {
		if (HasNoBlocks(delete_relid))
			continue;
		appendStringInfo(&buf, "%sSELECT row_id FROM %s", separator, pgddb_relation_name(delete_relid));
		separator = " UNION ALL ";
	}
	if (separator[1] == 'U')
		appendStringInfoChar(&buf, ')');
	for (Oid data_relid : buffer.data_relid) {
		if (!HasNoBlocks(data_relid))
			appendStringInfo(&buf, " UNION ALL SELECT %sNULL, %s%s FROM %s", columns.data, kVidColumn,
			                 buffer_extra.data, pgddb_relation_name(data_relid));
	}
	appendStringInfoChar(&buf, ')');
	return buf.data;
}

/* ---- DELETE, UPDATE, MERGE ----------------------------------------- */

/* What a row of the DuckDB SELECT behind an UPDATE or MERGE asks for. */
enum VolatileAction { kActionNone = 0, kActionUpdate = 1, kActionDelete = 2, kActionInsert = 3 };

/* Columns of that SELECT that precede the new row's values. */
constexpr int kFileRowColumn = 0;
constexpr int kBufferRowColumn = 1;
constexpr int kActionColumn = 2;
constexpr int kFirstValueColumn = 3;

struct VolatileDeleteState {
	CustomScanState css;
	Oid relid;
	CmdType command;
	/* PostgreSQL DELETEs on both buffer generations, or NIL when DuckDB also finds the buffered victims. */
	List *buffer_deletes;
	/* One expression per column of the new row, over the child's output; NIL for DELETE. */
	List *new_row;
	bool finished;
};

Node *VolatileDelete_CreateCustomScanState(CustomScan *cscan);
void VolatileDelete_BeginCustomScan(CustomScanState *node, EState *estate, int eflags);
TupleTableSlot *VolatileDelete_ExecCustomScan(CustomScanState *node);
void VolatileDelete_EndCustomScan(CustomScanState *node);
void VolatileDelete_ReScanCustomScan(CustomScanState *node);
void VolatileDelete_ExplainCustomScan(CustomScanState *node, List *ancestors, ExplainState *es);

CustomExecMethods volatile_delete_exec_methods = {
    .CustomName = "DuckLakeVolatileModify",
    .BeginCustomScan = VolatileDelete_BeginCustomScan,
    .ExecCustomScan = VolatileDelete_ExecCustomScan,
    .EndCustomScan = VolatileDelete_EndCustomScan,
    .ReScanCustomScan = VolatileDelete_ReScanCustomScan,
    .MarkPosCustomScan = NULL,
    .RestrPosCustomScan = NULL,
    .EstimateDSMCustomScan = NULL,
    .InitializeDSMCustomScan = NULL,
    .ReInitializeDSMCustomScan = NULL,
    .InitializeWorkerCustomScan = NULL,
    .ShutdownCustomScan = NULL,
    .ExplainCustomScan = VolatileDelete_ExplainCustomScan,
};

CustomScanMethods volatile_delete_scan_methods = {
    .CustomName = "DuckLakeVolatileModify",
    .CreateCustomScanState = VolatileDelete_CreateCustomScanState,
};

Node *
VolatileDelete_CreateCustomScanState(CustomScan *cscan) {
	VolatileDeleteState *state = (VolatileDeleteState *)palloc0(sizeof(VolatileDeleteState));
	NodeSetTag(state, T_CustomScanState);
	state->css.methods = &volatile_delete_exec_methods;
	state->relid = (Oid)intVal((Node *)linitial(cscan->custom_private));
	state->buffer_deletes = (List *)lsecond(cscan->custom_private);
	state->command = (CmdType)intVal((Node *)lthird(cscan->custom_private));
	state->new_row = (List *)lfourth(cscan->custom_private);
	return (Node *)state;
}

void
VolatileDelete_BeginCustomScan(CustomScanState *node, EState *estate, int eflags) {
	CustomScan *cscan = castNode(CustomScan, node->ss.ps.plan);
	node->custom_ps = list_make1(ExecInitNode((Plan *)linitial(cscan->custom_plans), estate, eflags));
	VolatileDeleteState *state = (VolatileDeleteState *)node;
	state->new_row = ExecInitExprList(state->new_row, &node->ss.ps);
}

uint64
SpiExecWithIds(const std::string &query, Datum ids, int expected) {
	Oid argtypes[1] = {INT8ARRAYOID};
	Datum args[1] = {ids};
	int ret = SPI_execute_with_args(query.c_str(), 1, argtypes, args, NULL, false, 0);
	if (ret != expected)
		elog(ERROR, "SPI_execute failed: %s: %s", SPI_result_code_string(ret), query.c_str());
	return SPI_processed;
}

HTAB *
MakeRowIdSet() {
	HASHCTL ctl = {};
	ctl.keysize = sizeof(int64);
	ctl.entrysize = sizeof(int64);
	ctl.hcxt = CurrentMemoryContext;
	return hash_create("volatile buffer row ids", 1024, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
}

/*
 * UPDATE and MERGE: the child returns, per affected row, the old version's row
 * id, an action and the new version. Old versions are removed like a DELETE
 * does and new versions are inserted into the buffer.
 */
uint64
ExecVolatileRowChanges(VolatileDeleteState *state, PlanState *child, const VolatileBuffer &buffer) {
	Tuplestorestate *rows = tuplestore_begin_heap(false, false, work_mem);
	ArrayBuildState *file_rows = initArrayResult(INT8OID, CurrentMemoryContext, false);
	ArrayBuildState *buffer_rows = initArrayResult(INT8OID, CurrentMemoryContext, false);
	HTAB *seen[2] = {MakeRowIdSet(), MakeRowIdSet()};
	bool affected_twice = false;
	uint64 old_rows = 0;
	for (;;) {
		TupleTableSlot *slot = ExecProcNode(child);
		if (TupIsNull(slot))
			break;
		bool isnull;
		int action = DatumGetInt32(slot_getattr(slot, kActionColumn + 1, &isnull));
		if (isnull || action == kActionNone)
			continue;
		if (action != kActionInsert) {
			bool in_buffer;
			Datum file_row = slot_getattr(slot, kFileRowColumn + 1, &in_buffer);
			int64 id = DatumGetInt64(in_buffer ? slot_getattr(slot, kBufferRowColumn + 1, &isnull) : file_row);
			bool found;
			hash_search(seen[in_buffer], &id, HASH_ENTER, &found);
			if (found) {
				/* A join matched the row more than once; UPDATE applies one match like PostgreSQL. */
				affected_twice = true;
				continue;
			}
			accumArrayResult(in_buffer ? buffer_rows : file_rows, Int64GetDatum(id), false, INT8OID,
			                 CurrentMemoryContext);
			old_rows++;
		}
		tuplestore_puttupleslot(rows, slot);
	}

	/* Errors are raised only now: the DuckDB query must not be abandoned while it runs. */
	if (affected_twice && state->command != CMD_UPDATE)
		ereport(ERROR, (errcode(ERRCODE_CARDINALITY_VIOLATION), errmsg("MERGE command cannot affect row a second time"),
		                errhint("Ensure that not more than one source row matches any one target row.")));

	int active = ActiveSlot(state->relid);
	SPI_connect();
	uint64 removed = SpiExecWithIds("INSERT INTO " + QualifiedBufferName(buffer.delete_relid[active]) +
	                                    " SELECT unnest($1) ON CONFLICT DO NOTHING",
	                                makeArrayResult(file_rows, CurrentMemoryContext), SPI_OK_INSERT);
	Datum buffer_ids = makeArrayResult(buffer_rows, CurrentMemoryContext);
	for (Oid data_relid : buffer.data_relid)
		removed +=
		    SpiExecWithIds("DELETE FROM " + QualifiedBufferName(data_relid) + " WHERE " + kVidColumn + " = ANY($1)",
		                   buffer_ids, SPI_OK_DELETE);
	SPI_finish();
	/* A new version must replace exactly one old one, or the row would be duplicated. */
	if (removed != old_rows)
		ereport(ERROR,
		        (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
		         errmsg("could not serialize access due to concurrent update"), errhint("Retry the transaction.")));

	Relation data_rel = table_open(buffer.data_relid[active], RowExclusiveLock);
	TupleDesc desc = RelationGetDescr(data_rel);
	Oid vid_sequence = get_relname_relid(psprintf("volatile_vid_%u", state->relid), DucklakeNamespaceOid());
	Datum *values = (Datum *)palloc(desc->natts * sizeof(Datum));
	bool *nulls = (bool *)palloc(desc->natts * sizeof(bool));
	TupleTableSlot *slot = MakeSingleTupleTableSlot(ExecGetResultType(child), &TTSOpsMinimalTuple);
	BulkInsertState bulk_insert = GetBulkInsertState();
	CommandId command_id = GetCurrentCommandId(true);
	ExprContext *econtext = state->css.ss.ps.ps_ExprContext;
	uint64 processed = 0;
	while (tuplestore_gettupleslot(rows, true, false, slot)) {
		slot_getallattrs(slot);
		int action = DatumGetInt32(slot->tts_values[kActionColumn]);
		processed++;
		if (action == kActionDelete)
			continue;

		/* The buffer has the table's columns at the same positions, then its row id. */
		ResetExprContext(econtext);
		econtext->ecxt_outertuple = slot;
		ListCell *value_cell = list_head(state->new_row);
		for (int i = 0; i < desc->natts - 1; i++) {
			Form_pg_attribute attr = TupleDescAttr(desc, i);
			nulls[i] = true;
			if (attr->attisdropped)
				continue;
			values[i] = ExecEvalExprSwitchContext((ExprState *)lfirst(value_cell), econtext, &nulls[i]);
			value_cell = lnext(state->new_row, value_cell);
			if (nulls[i] && attr->attnotnull)
				ereport(ERROR, (errcode(ERRCODE_NOT_NULL_VIOLATION),
				                errmsg("null value in column \"%s\" of relation \"%s\" violates not-null constraint",
				                       NameStr(attr->attname), get_rel_name(state->relid))));
		}
		values[desc->natts - 1] = Int64GetDatum(nextval_internal(vid_sequence, false));
		nulls[desc->natts - 1] = false;
		HeapTuple tuple = heap_form_tuple(desc, values, nulls);
		heap_insert(data_rel, tuple, command_id, 0, bulk_insert);
		heap_freetuple(tuple);
	}
	FreeBulkInsertState(bulk_insert);
	ExecDropSingleTupleTableSlot(slot);
	tuplestore_end(rows);
	table_close(data_rel, NoLock);
	return processed;
}

TupleTableSlot *
VolatileDelete_ExecCustomScan(CustomScanState *node) {
	VolatileDeleteState *state = (VolatileDeleteState *)node;
	if (state->finished)
		return NULL;
	state->finished = true;

	/* The DuckDB child returns its plan instead of rows under EXPLAIN. */
	if (ActivePortal && ActivePortal->commandTag == CMDTAG_EXPLAIN)
		ereport(ERROR,
		        (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		         errmsg("EXPLAIN ANALYZE of DELETE, UPDATE and MERGE is not supported on a table with a volatile "
		                "buffer")));

	VolatileBuffer buffer;
	if (!GetVolatileBuffer(state->relid, &buffer))
		elog(ERROR, "volatile buffer of relation %u disappeared", state->relid);

	/* A cached plan reaches here without the planner's locks. */
	LockRelationOid(state->relid, RowExclusiveLock);
	for (Oid data_relid : buffer.data_relid)
		LockRelationOid(data_relid, RowExclusiveLock);

	PlanState *child = (PlanState *)linitial(node->custom_ps);
	if (state->command != CMD_DELETE) {
		node->ss.ps.state->es_processed = ExecVolatileRowChanges(state, child, buffer);
		return NULL;
	}

	/* Collect every victim before writing, so the scan never sees its own effects. */
	ArrayBuildState *file_rows = initArrayResult(INT8OID, CurrentMemoryContext, false);
	ArrayBuildState *buffer_rows = initArrayResult(INT8OID, CurrentMemoryContext, false);
	for (;;) {
		TupleTableSlot *slot = ExecProcNode(child);
		if (TupIsNull(slot))
			break;
		bool isnull;
		Datum file_row = slot_getattr(slot, kFileRowColumn + 1, &isnull);
		if (!isnull)
			accumArrayResult(file_rows, file_row, false, INT8OID, CurrentMemoryContext);
		Datum buffer_row = slot_getattr(slot, kBufferRowColumn + 1, &isnull);
		if (!isnull)
			accumArrayResult(buffer_rows, buffer_row, false, INT8OID, CurrentMemoryContext);
	}

	uint64 processed = 0;
	ListCell *lc;
	foreach (lc, state->buffer_deletes) {
		EState *estate = node->ss.ps.state;
		QueryDesc *desc = CreateQueryDesc((PlannedStmt *)lfirst(lc), "", GetActiveSnapshot(), InvalidSnapshot,
		                                  None_Receiver, estate->es_param_list_info, estate->es_queryEnv, 0);
		ExecutorStart(desc, 0);
#if PG_VERSION_NUM >= 180000
		ExecutorRun(desc, ForwardScanDirection, 0);
#else
		ExecutorRun(desc, ForwardScanDirection, 0, true);
#endif
		processed += desc->estate->es_processed;
		ExecutorFinish(desc);
		ExecutorEnd(desc);
		FreeQueryDesc(desc);
	}

	SPI_connect();
	/* A join can return a victim more than once, and a concurrent DELETE may have tombstoned it first. */
	processed += SpiExecWithIds("INSERT INTO " + QualifiedBufferName(buffer.delete_relid[ActiveSlot(state->relid)]) +
	                                " SELECT DISTINCT unnest($1) ON CONFLICT DO NOTHING",
	                            makeArrayResult(file_rows, CurrentMemoryContext), SPI_OK_INSERT);
	if (state->buffer_deletes == NIL) {
		Datum vids = makeArrayResult(buffer_rows, CurrentMemoryContext);
		for (Oid data_relid : buffer.data_relid)
			processed +=
			    SpiExecWithIds("DELETE FROM " + QualifiedBufferName(data_relid) + " WHERE " + kVidColumn + " = ANY($1)",
			                   vids, SPI_OK_DELETE);
	}
	SPI_finish();

	node->ss.ps.state->es_processed = processed;
	return NULL;
}

void
VolatileDelete_EndCustomScan(CustomScanState *node) {
	ExecEndNode((PlanState *)linitial(node->custom_ps));
}

void
VolatileDelete_ReScanCustomScan(CustomScanState * /*node*/) {
}

void
VolatileDelete_ExplainCustomScan(CustomScanState *node, List * /*ancestors*/, ExplainState *es) {
	VolatileDeleteState *state = (VolatileDeleteState *)node;
	if (state->command != CMD_DELETE)
		ExplainPropertyText("New Rows", "inserted into the buffer by PostgreSQL", es);
	ExplainPropertyText("Buffered Rows", state->buffer_deletes != NIL ? "deleted by PostgreSQL" : "found by DuckDB",
	                    es);
}

/* PostgreSQL's own plan for the same DELETE aimed at the buffer table. */
PlannedStmt *
PlanBufferDelete(Query *parse, const char *query_string, int cursor_options, ParamListInfo bound_params,
                 Oid buffer_relid) {
	LockRelationOid(buffer_relid, RowExclusiveLock);
	Query *query = (Query *)copyObjectImpl(parse);
	RangeTblEntry *rte = rt_fetch(query->resultRelation, query->rtable);
#if PG_VERSION_NUM >= 160000
	getRTEPermissionInfo(query->rteperminfos, rte)->relid = buffer_relid;
#endif
	rte->relid = buffer_relid;
#if PG_VERSION_NUM >= 190000
	return standard_planner(query, query_string, cursor_options, bound_params, NULL);
#else
	return standard_planner(query, query_string, cursor_options, bound_params);
#endif
}

Expr *
AssignedValue(List *target_list, AttrNumber attno) {
	ListCell *lc;
	foreach (lc, target_list) {
		TargetEntry *tle = (TargetEntry *)lfirst(lc);
		if (!tle->resjunk && tle->resno == attno)
			return tle->expr;
	}
	return NULL;
}

Expr *
ColumnVar(int rti, Form_pg_attribute attr) {
	return (Expr *)makeVar(rti, attr->attnum, attr->atttypid, attr->atttypmod, attr->attcollation, 0);
}

Expr *
ActionConst(int action) {
	return (Expr *)makeConst(INT4OID, -1, InvalidOid, sizeof(int32), Int32GetDatum(action), false, true);
}

void
AddCase(CaseExpr *case_expr, Expr *condition, Expr *result) {
	CaseWhen *when = makeNode(CaseWhen);
	when->expr = (Expr *)copyObjectImpl(condition);
	when->result = result;
	when->location = -1;
	case_expr->args = lappend(case_expr->args, when);
}

CaseExpr *
MakeCase(Oid type, int32 typmod, Oid collation) {
	CaseExpr *case_expr = makeNode(CaseExpr);
	case_expr->casetype = type;
	case_expr->casecollid = collation;
	case_expr->defresult = (Expr *)makeNullConst(type, typmod, collation);
	case_expr->location = -1;
	return case_expr;
}

/* The action and the new row an UPDATE produces for each row it selects. */
List *
UpdateOutputs(Query *parse, Relation rel, int rti) {
	List *outputs = list_make1(ActionConst(kActionUpdate));
	TupleDesc desc = RelationGetDescr(rel);
	for (int i = 0; i < desc->natts; i++) {
		Form_pg_attribute attr = TupleDescAttr(desc, i);
		if (attr->attisdropped)
			continue;
		Expr *value = AssignedValue(parse->targetList, attr->attnum);
		outputs = lappend(outputs, value ? value : ColumnVar(rti, attr));
	}
	return outputs;
}

#if PG_VERSION_NUM >= 150000
bool
ActsOnMatched(MergeAction *action) {
#if PG_VERSION_NUM >= 170000
	if (action->matchKind == MERGE_WHEN_NOT_MATCHED_BY_SOURCE)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("MERGE ... WHEN NOT MATCHED BY SOURCE is not supported on a table with a volatile "
		                       "buffer")));
	return action->matchKind == MERGE_WHEN_MATCHED;
#else
	return action->matched;
#endif
}

/* The deparser wants a join's range table entry to list the columns of both inputs. */
void
AddJoinColumns(Query *parse, RangeTblEntry *join_rte, Node *input, bool is_left) {
	int rti = IsA(input, RangeTblRef) ? ((RangeTblRef *)input)->rtindex : castNode(JoinExpr, input)->rtindex;
	List *names = NIL;
	List *vars = NIL;
#if PG_VERSION_NUM >= 180000
	expandRTE(rt_fetch(rti, parse->rtable), rti, 0, VAR_RETURNING_DEFAULT, -1, false, &names, &vars);
#else
	expandRTE(rt_fetch(rti, parse->rtable), rti, 0, -1, false, &names, &vars);
#endif
	ListCell *lc;
	foreach (lc, vars) {
		List **columns = is_left ? &join_rte->joinleftcols : &join_rte->joinrightcols;
		*columns = lappend_int(*columns, ((Var *)lfirst(lc))->varattno);
	}
	join_rte->joinaliasvars = list_concat(join_rte->joinaliasvars, vars);
	join_rte->eref->colnames = list_concat(join_rte->eref->colnames, names);
}

/* Make the MERGE's FROM clause "source [LEFT] JOIN target ON condition". */
void
JoinMergeTarget(Query *parse, int rti) {
	bool keep_unmatched = false;
	ListCell *lc;
	foreach (lc, parse->mergeActionList)
		keep_unmatched |= !ActsOnMatched((MergeAction *)lfirst(lc));

	RangeTblEntry *join_rte = makeNode(RangeTblEntry);
	join_rte->rtekind = RTE_JOIN;
	join_rte->jointype = keep_unmatched ? JOIN_LEFT : JOIN_INNER;
	join_rte->eref = makeAlias("merge_join", NIL);
	join_rte->inFromCl = true;
	parse->rtable = lappend(parse->rtable, join_rte);

	RangeTblRef *target = makeNode(RangeTblRef);
	target->rtindex = rti;
	JoinExpr *join = makeNode(JoinExpr);
	join->jointype = join_rte->jointype;
	join->larg = (Node *)linitial(parse->jointree->fromlist);
	join->rarg = (Node *)target;
#if PG_VERSION_NUM >= 170000
	join->quals = parse->mergeJoinCondition;
	parse->mergeJoinCondition = NULL;
#else
	join->quals = parse->jointree->quals;
#endif
	join->rtindex = list_length(parse->rtable);
	AddJoinColumns(parse, join_rte, join->larg, true);
	AddJoinColumns(parse, join_rte, join->rarg, false);
	parse->jointree = makeFromExpr(list_make1(join), NULL);
}

/*
 * The action and the new row a MERGE produces for each joined row: the first
 * WHEN clause that applies decides both. target_exists tells a matched row.
 */
List *
MergeOutputs(Query *parse, Relation rel, int rti, Expr *target_exists) {
	List *conditions = NIL;
	CaseExpr *action_case = MakeCase(INT4OID, -1, InvalidOid);
	ListCell *lc;
	foreach (lc, parse->mergeActionList) {
		MergeAction *action = (MergeAction *)lfirst(lc);
		Expr *condition = ActsOnMatched(action) ? target_exists : make_notclause(target_exists);
		condition = (Expr *)make_and_qual((Node *)copyObjectImpl(condition), action->qual);
		conditions = lappend(conditions, condition);
		int code = action->commandType == CMD_UPDATE   ? kActionUpdate
		           : action->commandType == CMD_DELETE ? kActionDelete
		           : action->commandType == CMD_INSERT ? kActionInsert
		                                               : kActionNone;
		AddCase(action_case, condition, ActionConst(code));
	}

	List *outputs = list_make1(action_case);
	TupleDesc desc = RelationGetDescr(rel);
	for (int i = 0; i < desc->natts; i++) {
		Form_pg_attribute attr = TupleDescAttr(desc, i);
		if (attr->attisdropped)
			continue;
		CaseExpr *value_case = MakeCase(attr->atttypid, attr->atttypmod, attr->attcollation);
		ListCell *action_cell;
		ListCell *condition_cell;
		forboth(action_cell, parse->mergeActionList, condition_cell, conditions) {
			MergeAction *action = (MergeAction *)lfirst(action_cell);
			if (action->commandType != CMD_UPDATE && action->commandType != CMD_INSERT)
				continue;
			Expr *value = AssignedValue(action->targetList, attr->attnum);
			if (!value && action->commandType == CMD_UPDATE)
				value = ColumnVar(rti, attr);
			if (value)
				AddCase(value_case, (Expr *)lfirst(condition_cell), value);
		}
		outputs = lappend(outputs, value_case->args ? (Expr *)value_case : value_case->defresult);
	}
	parse->mergeActionList = NIL;
	return outputs;
}
#endif

/*
 * The new row's columns as expressions over the DuckDB SELECT's output, whose
 * types can differ from the columns', e.g. in their type modifier.
 */
List *
NewRowExprs(Plan *plan, Relation rel) {
	List *exprs = NIL;
	TupleDesc desc = RelationGetDescr(rel);
	int column = kFirstValueColumn;
	for (int i = 0; i < desc->natts; i++) {
		Form_pg_attribute attr = TupleDescAttr(desc, i);
		if (attr->attisdropped)
			continue;
		Node *source = (Node *)list_nth_node(TargetEntry, plan->targetlist, column++)->expr;
		Oid type = exprType(source);
		int32 typmod = exprTypmod(source);
		Node *value = (Node *)makeVar(OUTER_VAR, column, type, typmod, exprCollation(source), 0);
		if (type != attr->atttypid || typmod != attr->atttypmod) {
			value = coerce_to_target_type(NULL, value, type, attr->atttypid, attr->atttypmod, COERCION_ASSIGNMENT,
			                              COERCE_IMPLICIT_CAST, -1);
			if (!value)
				elog(ERROR, "cannot coerce column \"%s\" from type %s to type %s", NameStr(attr->attname),
				     format_type_be(type), format_type_be(attr->atttypid));
		}
		exprs = lappend(exprs, value);
	}
	return exprs;
}

} // namespace

bool
GetVolatileBuffer(Oid relid, VolatileBuffer *buffer) {
	Oid nsp = DucklakeNamespaceOid();
	if (!OidIsValid(nsp))
		return false;

	for (int slot = 0; slot < 2; slot++) {
		char name[NAMEDATALEN];
		snprintf(name, sizeof(name), "volatile_data_%u_%d", relid, slot);
		buffer->data_relid[slot] = get_relname_relid(name, nsp);
		snprintf(name, sizeof(name), "volatile_delete_%u_%d", relid, slot);
		buffer->delete_relid[slot] = get_relname_relid(name, nsp);
		if (!OidIsValid(buffer->data_relid[slot]) || !OidIsValid(buffer->delete_relid[slot]))
			return false;
	}
	return true;
}

namespace {

std::string
BufferTableName(const char *kind, Oid relid, int slot) {
	return "ducklake.volatile_" + std::string(kind) + "_" + std::to_string(relid) + "_" + std::to_string(slot);
}

std::string
VidSequenceName(Oid relid) {
	return "ducklake.volatile_vid_" + std::to_string(relid);
}

/* The buffer's relations belong to the table: they are dropped with it and readable by the DuckLake roles. */
void
AttachToTable(Oid relid, const std::vector<std::string> &names, bool sequence) {
	std::string roles;
	for (const char *role : {superuser_role, writer_role, reader_role}) {
		if (role && role[0] != '\0' && OidIsValid(get_role_oid(role, true)))
			roles += std::string(roles.empty() ? "" : ", ") + quote_identifier(role);
	}
	ObjectAddress table = {RelationRelationId, relid, 0};
	for (auto &name : names) {
		if (!roles.empty())
			SpiExec(std::string("GRANT ALL ON ") + (sequence ? "SEQUENCE " : "") + name + " TO " + roles,
			        SPI_OK_UTILITY);
		ObjectAddress object = {RelationRelationId,
		                        get_relname_relid(name.substr(name.find('.') + 1).c_str(), DucklakeNamespaceOid()), 0};
		recordDependencyOn(&object, &table, DEPENDENCY_INTERNAL);
	}
}

/*
 * Heap tables with the table's columns at the same positions, dropped ones
 * included, followed by the buffer row id. Both generations draw row ids from
 * one sequence, so an id names a row in either.
 */
void
CreateDataTables(Oid relid) {
	std::string columns;
	std::vector<std::string> dropped;
	Relation rel = table_open(relid, AccessShareLock);
	TupleDesc desc = RelationGetDescr(rel);
	for (int i = 0; i < desc->natts; i++) {
		Form_pg_attribute attr = TupleDescAttr(desc, i);
		if (attr->attisdropped) {
			dropped.push_back("__ducklake_dropped_" + std::to_string(attr->attnum));
			columns += dropped.back() + " int, ";
			continue;
		}
		columns += std::string(quote_identifier(NameStr(attr->attname))) + " " +
		           format_type_with_typemod(attr->atttypid, attr->atttypmod);
		if (OidIsValid(attr->attcollation) && attr->attcollation != get_typcollation(attr->atttypid))
			columns += std::string(" COLLATE ") + generate_collation_name(attr->attcollation);
		columns += attr->attnotnull ? " NOT NULL, " : ", ";
	}
	table_close(rel, AccessShareLock);

	std::vector<std::string> names = {BufferTableName("data", relid, 0), BufferTableName("data", relid, 1)};
	for (auto &name : names) {
		SpiExec("CREATE TABLE " + name + " (" + columns + kVidColumn + " bigint NOT NULL DEFAULT nextval('" +
		            VidSequenceName(relid) + "')) USING heap",
		        SPI_OK_UTILITY);
		for (auto &column : dropped)
			SpiExec("ALTER TABLE " + name + " DROP COLUMN " + column, SPI_OK_UTILITY);
	}
	AttachToTable(relid, names, false);
}

} // namespace

void
CreateVolatileBuffer(Oid relid) {
	SpiExec("CREATE SEQUENCE " + VidSequenceName(relid), SPI_OK_UTILITY);
	AttachToTable(relid, {VidSequenceName(relid)}, true);
	CreateDataTables(relid);

	std::vector<std::string> delete_names = {BufferTableName("delete", relid, 0), BufferTableName("delete", relid, 1)};
	for (auto &name : delete_names)
		SpiExec("CREATE TABLE " + name + " (row_id bigint PRIMARY KEY) USING heap", SPI_OK_UTILITY);
	AttachToTable(relid, delete_names, false);

	SpiExec("INSERT INTO ducklake.volatile_buffer (relid) VALUES (" + std::to_string(relid) + ")", SPI_OK_INSERT);
	CommandCounterIncrement();
}

void
TruncateVolatileBuffer(Oid relid) {
	VolatileBuffer buffer;
	if (!GetVolatileBuffer(relid, &buffer))
		return;
	SPI_connect();
	SpiExec("TRUNCATE " + QualifiedBufferName(buffer.data_relid[0]) + ", " + QualifiedBufferName(buffer.data_relid[1]) +
	            ", " + QualifiedBufferName(buffer.delete_relid[0]) + ", " + QualifiedBufferName(buffer.delete_relid[1]),
	        SPI_OK_UTILITY);
	SPI_finish();
}

void
ForgetDroppedVolatileBuffers() {
	if (!OidIsValid(get_relname_relid(kRegistry, DucklakeNamespaceOid())))
		return;
	SpiExec(R"(
		DELETE FROM ducklake.volatile_buffer
		WHERE relid IN (SELECT objid FROM pg_catalog.pg_event_trigger_dropped_objects() WHERE object_type = 'table')
		)",
	        SPI_OK_DELETE);
}

Oid
RewriteVolatileInsert(Query *parse) {
	if (parse->commandType != CMD_INSERT)
		return InvalidOid;

	RangeTblEntry *rte = rt_fetch(parse->resultRelation, parse->rtable);
	Oid relid = rte->relid;
	VolatileBuffer buffer;
	if (rte->rtekind != RTE_RELATION || !GetVolatileBuffer(relid, &buffer))
		return InvalidOid;

	if (parse->onConflict)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("ON CONFLICT is not supported on a table with a volatile buffer")));

	/* The buffer has the table's columns in the same positions, so only the relation changes. */
	Oid data_relid = buffer.data_relid[ActiveSlot(relid)];
	Relation buffer_rel = table_open(data_relid, RowExclusiveLock);
#if PG_VERSION_NUM >= 160000
	getRTEPermissionInfo(parse->rteperminfos, rte)->relid = data_relid;
#endif
	rte->relid = data_relid;

	AttrNumber vid_attno = RelationGetNumberOfAttributes(buffer_rel);
	Node *vid_default = build_column_default(buffer_rel, vid_attno);
	parse->targetList =
	    lappend(parse->targetList, makeTargetEntry((Expr *)vid_default, vid_attno, pstrdup(kVidColumn), false));
	table_close(buffer_rel, NoLock);
	return relid;
}

PlannedStmt *
PlanVolatileDml(Query *parse, const char *query_string, int cursor_options, ParamListInfo bound_params,
                bool postgres_can_evaluate) {
	if (parse->commandType != CMD_DELETE && parse->commandType != CMD_UPDATE
#if PG_VERSION_NUM >= 150000
	    && parse->commandType != CMD_MERGE
#endif
	)
		return NULL;

	RangeTblEntry *rte = rt_fetch(parse->resultRelation, parse->rtable);
	VolatileBuffer buffer;
	if (rte->rtekind != RTE_RELATION || !GetVolatileBuffer(rte->relid, &buffer))
		return NULL;

	CmdType command = parse->commandType;
	bool is_merge = command != CMD_DELETE && command != CMD_UPDATE;
	int rti = parse->resultRelation;
	Oid relid = rte->relid;
	if (parse->returningList != NIL)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("RETURNING is not supported for DELETE, UPDATE and MERGE on a table with a volatile "
		                       "buffer")));

#if PG_VERSION_NUM >= 160000
	ExecCheckPermissions(parse->rtable, parse->rteperminfos, true);
#else
	ExecCheckRTPerms(parse->rtable, true);
#endif

	/* A DELETE that reads only its target is split: PostgreSQL deletes buffered rows, DuckDB scans the files. */
	List *buffer_deletes = NIL;
	if (command == CMD_DELETE && postgres_can_evaluate && list_length(parse->rtable) == 1 && !parse->hasSubLinks &&
	    parse->cteList == NIL) {
		for (Oid data_relid : buffer.data_relid)
			buffer_deletes = lappend(buffer_deletes,
			                         PlanBufferDelete(parse, query_string, cursor_options, bound_params, data_relid));
	}

	/*
	 * The statement becomes a SELECT with the same FROM and WHERE that returns
	 * each affected row's id and, for UPDATE and MERGE, what to do with it.
	 */
	Expr *file_row = (Expr *)makeVar(rti, kFileRowIdAttno, INT8OID, -1, InvalidOid, 0);
	Expr *buffer_row = (Expr *)makeVar(rti, kBufferVidAttno, INT8OID, -1, InvalidOid, 0);
	NullTest *in_file = makeNode(NullTest);
	in_file->arg = (Expr *)copyObjectImpl(file_row);
	in_file->nulltesttype = IS_NOT_NULL;
	in_file->location = -1;

	Relation rel = table_open(relid, NoLock);
	List *outputs = NIL;
	if (command == CMD_UPDATE) {
		outputs = UpdateOutputs(parse, rel, rti);
#if PG_VERSION_NUM >= 150000
	} else if (is_merge) {
		NullTest *in_buffer = (NullTest *)copyObjectImpl(in_file);
		in_buffer->arg = (Expr *)copyObjectImpl(buffer_row);
		JoinMergeTarget(parse, rti);
		outputs = MergeOutputs(parse, rel, rti, makeBoolExpr(OR_EXPR, list_make2(in_file, in_buffer), -1));
#endif
	}

	if (!is_merge) {
		bool in_from = false;
		ListCell *lc;
		foreach (lc, parse->jointree->fromlist) {
			Node *item = (Node *)lfirst(lc);
			in_from |= IsA(item, RangeTblRef) && ((RangeTblRef *)item)->rtindex == rti;
		}
		if (!in_from) {
			RangeTblRef *target = makeNode(RangeTblRef);
			target->rtindex = rti;
			parse->jointree->fromlist = lcons(target, parse->jointree->fromlist);
		}
	}
	/* Buffered rows have no file row id, so this leaves DuckDB only the data files to scan. */
	if (buffer_deletes != NIL)
		parse->jointree->quals = make_and_qual(parse->jointree->quals, (Node *)in_file);

	parse->commandType = CMD_SELECT;
	parse->resultRelation = 0;
	rt_fetch(rti, parse->rtable)->inFromCl = true;
	parse->targetList = list_make2(makeTargetEntry(file_row, 1, pstrdup("file_row"), false),
	                               makeTargetEntry(buffer_row, 2, pstrdup("buffer_row"), false));
	ListCell *output_cell;
	foreach (output_cell, outputs) {
		int resno = list_length(parse->targetList) + 1;
		parse->targetList = lappend(
		    parse->targetList, makeTargetEntry((Expr *)lfirst(output_cell), resno, psprintf("new_%d", resno), false));
	}

	PlannedStmt *stmt = pgddb::PlanNode(parse, cursor_options, /*throw_error=*/true);
	List *new_row = command == CMD_DELETE ? NIL : NewRowExprs(stmt->planTree, rel);
	table_close(rel, NoLock);

	ListCell *delete_cell;
	foreach (delete_cell, buffer_deletes) {
		PlannedStmt *buffer_delete = (PlannedStmt *)lfirst(delete_cell);
		stmt->relationOids = list_concat(stmt->relationOids, buffer_delete->relationOids);
		stmt->invalItems = list_concat(stmt->invalItems, buffer_delete->invalItems);
	}

	CustomScan *cscan = makeNode(CustomScan);
	cscan->methods = &volatile_delete_scan_methods;
	cscan->custom_plans = list_make1(stmt->planTree);
	cscan->custom_private = list_make4(makeInteger((int)relid), buffer_deletes, makeInteger((int)command), new_row);

	stmt->commandType = command;
	stmt->planTree = (Plan *)cscan;
	return stmt;
}

bool
RewriteVolatileCopyFrom(CopyStmt *stmt) {
	if (!stmt->is_from || !stmt->relation)
		return false;

	Relation rel = table_openrv(stmt->relation, RowExclusiveLock);
	Oid relid = RelationGetRelid(rel);
	VolatileBuffer buffer;
	if (!GetVolatileBuffer(relid, &buffer)) {
		table_close(rel, RowExclusiveLock);
		return false;
	}

	AclResult aclresult = pg_class_aclcheck(relid, GetUserId(), ACL_INSERT);
	if (aclresult != ACLCHECK_OK)
		aclcheck_error(aclresult, OBJECT_TABLE, RelationGetRelationName(rel));

	/* An empty column list would also name the buffer's own row id column. */
	if (stmt->attlist == NIL) {
		TupleDesc desc = RelationGetDescr(rel);
		for (int i = 0; i < desc->natts; i++) {
			Form_pg_attribute attr = TupleDescAttr(desc, i);
			if (!attr->attisdropped)
				stmt->attlist = lappend(stmt->attlist, makeString(pstrdup(NameStr(attr->attname))));
		}
	}
	table_close(rel, NoLock);

	stmt->relation =
	    makeRangeVar(pstrdup(PGDUCKLAKE_PG_SCHEMA), get_rel_name(buffer.data_relid[ActiveSlot(relid)]), -1);
	return true;
}

void
InitVolatileBuffer() {
	RegisterCustomScanMethods(&volatile_delete_scan_methods);
	Register_pgddb_query_relation(VolatileQueryRelation);
}

namespace {

/* Count under the active snapshot, the one DuckDB's heap scans also use. */
int64
CountRows(Oid relid) {
	std::string query = "SELECT count(*) FROM " + QualifiedBufferName(relid);
	int ret = SPI_execute(query.c_str(), true, 1);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_execute failed: %s: %s", SPI_result_code_string(ret), query.c_str());
	bool isnull;
	return DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull));
}

bool
HasRows(Oid relid) {
	std::string query = "SELECT 1 FROM " + QualifiedBufferName(relid) + " LIMIT 1";
	int ret = SPI_execute(query.c_str(), true, 1);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_execute failed: %s: %s", SPI_result_code_string(ret), query.c_str());
	return SPI_processed > 0;
}

bool
RotateVolatileBuffer_Cpp(Oid relid) {
	/* Wait out a running drain first: a queued exclusive lock request would block writers meanwhile. */
	LockRelationOid(relid, ShareUpdateExclusiveLock);
	LockRelationOid(relid, AccessExclusiveLock);
	VolatileBuffer buffer;
	if (!GetVolatileBuffer(relid, &buffer))
		return false;
	/* Cached INSERT plans lock only the buffer table they write. */
	for (Oid buffer_relid :
	     {buffer.data_relid[0], buffer.data_relid[1], buffer.delete_relid[0], buffer.delete_relid[1]})
		LockRelationOid(buffer_relid, AccessExclusiveLock);

	int active = ActiveSlot(relid);
	PushActiveSnapshot(GetTransactionSnapshot());
	SPI_connect();
	bool frozen_pending = HasRows(buffer.data_relid[1 - active]) || HasRows(buffer.delete_relid[1 - active]);
	bool has_work = HasRows(buffer.data_relid[active]) || HasRows(buffer.delete_relid[active]);
	bool rotate = !frozen_pending && has_work;
	if (rotate) {
		SpiExec("UPDATE ducklake.volatile_buffer SET generation = generation + 1 WHERE relid = " +
		            std::to_string(relid),
		        SPI_OK_UPDATE);
		/* Cached INSERT plans target the generation that was active when they were built. */
		CacheInvalidateRelcacheByRelid(relid);
	}
	SPI_finish();
	PopActiveSnapshot();
	return rotate;
}

/* A backend with an engine reads the buffer tables in place; without one the worker fetches them from it. */
bool
FlushesInWorker() {
	return !backend_duckdb && RunsInWorker();
}

void
CommitDuckDB() {
	if (FlushesInWorker()) {
		if (WorkerTransactionOpen())
			CommitWorkerTransaction();
		return;
	}
	auto *connection = DuckDBManager::Get().GetConnection();
	if (connection->context->transaction.HasActiveTransaction())
		DuckDBQueryOrThrow(*connection, "COMMIT");
}

void
RollbackDuckDB() {
	if (FlushesInWorker())
		RollbackWorkerTransaction();
	else
		DuckDBQueryOrThrow(*DuckDBManager::Get().GetConnection(), "ROLLBACK");
}

void
RunInOpenTransaction(const std::string &query) {
	if (FlushesInWorker())
		QueryInWorker(query, /*user_sql=*/false, /*force_transaction=*/true);
	else
		DuckDBQueryOrThrow(*DuckDBManager::Get().GetConnection(/*force_transaction=*/true), query);
}

/* Stage the given tombstones and rows in a new DuckDB transaction; data files are written here. */
void
WriteBuffer(Oid relid, const std::vector<Oid> &data_relids, const std::vector<Oid> &delete_relids) {
	std::string lake_table = pgddb_relation_name(relid);

	if (!delete_relids.empty()) {
		std::string tombstones;
		for (Oid delete_relid : delete_relids)
			tombstones += std::string(tombstones.empty() ? "" : " UNION ALL ") + "SELECT row_id FROM " +
			              pgddb_relation_name(delete_relid);
		RunInOpenTransaction("DELETE FROM " + lake_table + " WHERE rowid IN (" + tombstones + ")");
	}
	if (data_relids.empty())
		return;

	/* The buffer's columns, not the table's: during ALTER TABLE the table is already altered. */
	std::string columns;
	Relation rel = table_open(data_relids[0], NoLock);
	TupleDesc desc = RelationGetDescr(rel);
	for (int i = 0; i < desc->natts - 1; i++) {
		Form_pg_attribute attr = TupleDescAttr(desc, i);
		if (!attr->attisdropped)
			columns += std::string(columns.empty() ? "" : ", ") + quote_identifier(NameStr(attr->attname));
	}
	table_close(rel, NoLock);

	std::string rows;
	for (Oid data_relid : data_relids)
		rows += std::string(rows.empty() ? "" : " UNION ALL ") + "SELECT " + columns + " FROM " +
		        pgddb_relation_name(data_relid);
	RunInOpenTransaction("INSERT INTO " + lake_table + " (" + columns + ") " + rows);
}

void
RecordFlush(Oid relid) {
	SpiExec(R"(
		UPDATE ducklake.volatile_buffer
		SET flushed_snapshot = (SELECT max(snapshot_id) FROM ducklake.ducklake_snapshot)
		WHERE relid = )" +
	            std::to_string(relid),
	        SPI_OK_UPDATE);
}

/* Flush both generations in the caller's transaction, holding the table exclusively until it ends. */
void
FlushVolatileBufferLocked_Cpp(Oid relid) {
	LockRelationOid(relid, AccessExclusiveLock);
	VolatileBuffer buffer;
	if (!GetVolatileBuffer(relid, &buffer))
		return;

	std::vector<Oid> data_relids;
	std::vector<Oid> delete_relids;
	for (int slot = 0; slot < 2; slot++) {
		LockRelationOid(buffer.data_relid[slot], AccessExclusiveLock);
		LockRelationOid(buffer.delete_relid[slot], AccessExclusiveLock);
		if (!HasNoBlocks(buffer.data_relid[slot]))
			data_relids.push_back(buffer.data_relid[slot]);
		if (!HasNoBlocks(buffer.delete_relid[slot]))
			delete_relids.push_back(buffer.delete_relid[slot]);
	}
	if (data_relids.empty() && delete_relids.empty())
		return;

	PushActiveSnapshot(GetTransactionSnapshot());
	SPI_connect();
	CommitDuckDB();
	WriteBuffer(relid, data_relids, delete_relids);
	/* Commit now: the snapshot id is assigned at commit and readers compare against it. */
	CommitDuckDB();
	RecordFlush(relid);
	std::string tables;
	for (int slot = 0; slot < 2; slot++)
		tables += std::string(slot ? ", " : "") + QualifiedBufferName(buffer.data_relid[slot]) + ", " +
		          QualifiedBufferName(buffer.delete_relid[slot]);
	SpiExec("TRUNCATE " + tables, SPI_OK_UTILITY);
	SPI_finish();
	PopActiveSnapshot();
}

void
DropBufferRelations(const std::vector<Oid> &relids) {
	ObjectAddresses *objects = new_object_addresses();
	for (Oid buffer_relid : relids) {
		/* The dependency that ties the relation to its table also forbids dropping it alone. */
		deleteDependencyRecordsForClass(RelationRelationId, buffer_relid, RelationRelationId, DEPENDENCY_INTERNAL);
		ObjectAddress object = {RelationRelationId, buffer_relid, 0};
		add_exact_object_address(&object, objects);
	}
	CommandCounterIncrement();
	performMultipleDeletions(objects, DROP_RESTRICT, PERFORM_DELETION_INTERNAL);
	free_object_addresses(objects);
	CommandCounterIncrement();
}

void
RebuildVolatileBuffer_Cpp(Oid relid) {
	VolatileBuffer buffer;
	if (!GetVolatileBuffer(relid, &buffer))
		return;
	DropBufferRelations({buffer.data_relid[0], buffer.data_relid[1]});
	SPI_connect();
	CreateDataTables(relid);
	SPI_finish();
	CommandCounterIncrement();
}

void
DropVolatileBuffer_Cpp(Oid relid) {
	FlushVolatileBufferLocked_Cpp(relid);
	VolatileBuffer buffer;
	if (!GetVolatileBuffer(relid, &buffer))
		return;
	DropBufferRelations({buffer.data_relid[0], buffer.data_relid[1], buffer.delete_relid[0], buffer.delete_relid[1],
	                     get_relname_relid(psprintf("volatile_vid_%u", relid), DucklakeNamespaceOid())});
	SPI_connect();
	SpiExec("DELETE FROM ducklake.volatile_buffer WHERE relid = " + std::to_string(relid), SPI_OK_DELETE);
	SPI_finish();
	CommandCounterIncrement();
}

void
DrainVolatileBuffer_Cpp(Oid relid) {
	/* Serializes drains and keeps the generations from rotating underneath. */
	LockRelationOid(relid, ShareUpdateExclusiveLock);
	VolatileBuffer buffer;
	if (!GetVolatileBuffer(relid, &buffer))
		return;

	int frozen = 1 - ActiveSlot(relid);
	Oid frozen_data = buffer.data_relid[frozen];
	Oid frozen_delete = buffer.delete_relid[frozen];

	PushActiveSnapshot(GetTransactionSnapshot());
	SPI_connect();
	int64 rows = CountRows(frozen_data);
	int64 deletes = CountRows(frozen_delete);
	if (rows == 0 && deletes == 0) {
		SPI_finish();
		PopActiveSnapshot();
		return;
	}

	/* Readers and writers keep running while the data files are written. */
	CommitDuckDB();
	WriteBuffer(relid, rows > 0 ? std::vector<Oid> {frozen_data} : std::vector<Oid> {},
	            deletes > 0 ? std::vector<Oid> {frozen_delete} : std::vector<Oid> {});
	SPI_finish();
	PopActiveSnapshot();

	/* No reader may pair the frozen generation with the snapshot that already contains it. */
	LockRelationOid(relid, AccessExclusiveLock);
	LockRelationOid(frozen_data, AccessExclusiveLock);
	LockRelationOid(frozen_delete, AccessExclusiveLock);

	PushActiveSnapshot(GetTransactionSnapshot());
	SPI_connect();
	int64 final_rows = CountRows(frozen_data);
	int64 final_deletes = CountRows(frozen_delete);
	if (final_rows != rows || final_deletes != deletes) {
		/* The frozen generation changed while it was written, e.g. a DELETE removed a frozen row. */
		RollbackDuckDB();
		WriteBuffer(relid, final_rows > 0 ? std::vector<Oid> {frozen_data} : std::vector<Oid> {},
		            final_deletes > 0 ? std::vector<Oid> {frozen_delete} : std::vector<Oid> {});
	}
	/* Commit now: the snapshot id is assigned at commit and readers compare against it. */
	CommitDuckDB();

	RecordFlush(relid);
	SpiExec("TRUNCATE " + QualifiedBufferName(frozen_data) + ", " + QualifiedBufferName(frozen_delete), SPI_OK_UTILITY);
	SPI_finish();
	PopActiveSnapshot();
}

} // namespace

bool
RotateVolatileBuffer(Oid relid) {
	return InvokeCPPFunc(RotateVolatileBuffer_Cpp, relid);
}

void
DrainVolatileBuffer(Oid relid) {
	InvokeCPPFunc(DrainVolatileBuffer_Cpp, relid);
}

void
FlushVolatileBufferLocked(Oid relid) {
	InvokeCPPFunc(FlushVolatileBufferLocked_Cpp, relid);
}

void
RebuildVolatileBuffer(Oid relid) {
	InvokeCPPFunc(RebuildVolatileBuffer_Cpp, relid);
}

bool
AlterVolatileBufferOption(AlterTableStmt *stmt) {
	DefElem *option = NULL;
	bool reset = false;
	int options = 0;
	ListCell *lc;
	foreach (lc, stmt->cmds) {
		AlterTableCmd *cmd = (AlterTableCmd *)lfirst(lc);
		if (cmd->subtype != AT_SetRelOptions && cmd->subtype != AT_ResetRelOptions)
			continue;
		ListCell *def_cell;
		foreach (def_cell, (List *)cmd->def) {
			DefElem *def = (DefElem *)lfirst(def_cell);
			options++;
			if (def->defnamespace && strcmp(def->defnamespace, PGDUCKLAKE_PG_SCHEMA) == 0) {
				option = def;
				reset = cmd->subtype == AT_ResetRelOptions;
			}
		}
	}
	if (!option)
		return false;
	if (list_length(stmt->cmds) != 1 || options != 1 || strcmp(option->defname, "volatile_buffer") != 0)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("ALTER TABLE can set only ducklake.volatile_buffer, and only on its own")));

	Relation rel = table_openrv_extended(stmt->relation, AccessExclusiveLock, stmt->missing_ok);
	if (!rel)
		return true;
	Oid relid = RelationGetRelid(rel);
	if (rel->rd_rel->relam != get_am_oid("ducklake", false))
		ereport(ERROR, (errcode(ERRCODE_WRONG_OBJECT_TYPE),
		                errmsg("\"%s\" is not a DuckLake table", RelationGetRelationName(rel))));
#if PG_VERSION_NUM >= 160000
	bool is_owner = object_ownercheck(RelationRelationId, relid, GetUserId());
#else
	bool is_owner = pg_class_ownercheck(relid, GetUserId());
#endif
	if (!is_owner)
		aclcheck_error(ACLCHECK_NOT_OWNER, OBJECT_TABLE, RelationGetRelationName(rel));
	table_close(rel, NoLock);

	bool enable = !reset && defGetBoolean(option);
	VolatileBuffer buffer;
	if (enable == GetVolatileBuffer(relid, &buffer))
		return true;

	PushActiveSnapshot(GetTransactionSnapshot());
	if (enable) {
		SPI_connect();
		CreateVolatileBuffer(relid);
		SPI_finish();
	} else {
		InvokeCPPFunc(DropVolatileBuffer_Cpp, relid);
	}
	PopActiveSnapshot();
	/* Cached plans were built for the other write path. */
	CacheInvalidateRelcacheByRelid(relid);
	return true;
}

} // namespace pgducklake

extern "C" {

/*
 * ducklake.flush_volatile_buffer(regclass): commits between its steps, so it
 * is a procedure and cannot run inside a transaction block.
 */
DECLARE_PG_FUNCTION(ducklake_flush_volatile_buffer) {
	Oid relid = PG_GETARG_OID(0);

	pgducklake::VolatileBuffer buffer;
	if (!pgducklake::GetVolatileBuffer(relid, &buffer))
		ereport(ERROR, (errcode(ERRCODE_WRONG_OBJECT_TYPE),
		                errmsg("table \"%s\" has no volatile buffer", get_rel_name(relid))));
#if PG_VERSION_NUM >= 160000
	bool is_owner = object_ownercheck(RelationRelationId, relid, GetUserId());
#else
	bool is_owner = pg_class_ownercheck(relid, GetUserId());
#endif
	if (!is_owner)
		aclcheck_error(ACLCHECK_NOT_OWNER, OBJECT_TABLE, get_rel_name(relid));

	if (!fcinfo->context || !IsA(fcinfo->context, CallContext) || ((CallContext *)fcinfo->context)->atomic)
		ereport(ERROR, (errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
		                errmsg("ducklake.flush_volatile_buffer cannot run inside a transaction block")));

	SPI_connect_ext(SPI_OPT_NONATOMIC);
	/* A generation left frozen by a failed flush goes first. */
	pgducklake::DrainVolatileBuffer(relid);
	SPI_commit();
	if (pgducklake::RotateVolatileBuffer(relid)) {
		SPI_commit();
		pgducklake::DrainVolatileBuffer(relid);
	}
	SPI_finish();
	PG_RETURN_VOID();
}

} // extern "C"
