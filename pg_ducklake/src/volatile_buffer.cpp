#include "pgducklake/volatile_buffer.hpp"

#include "pgducklake/constants.hpp"
#include "pgducklake/duckdb_manager.hpp"
#include "pgducklake/ducklake_types.hpp"
#include "pgducklake/guc.hpp"

#include <string>

#include "pgddb/pgddb_planner.hpp"

#include <duckdb/catalog/catalog.hpp>
#include <duckdb/common/string_util.hpp>
#include <duckdb/parser/keyword_helper.hpp>
#include <storage/ducklake_transaction.hpp>

extern "C" {
#include "postgres.h"

#include "access/genam.h"
#include "access/htup_details.h"
#include "access/table.h"
#include "access/xact.h"
#include "catalog/dependency.h"
#include "catalog/namespace.h"
#include "catalog/pg_class.h"
#include "catalog/pg_type.h"
#include "commands/explain.h"
#if PG_VERSION_NUM >= 180000
#include "commands/explain_format.h"
#endif
#include "executor/executor.h"
#include "executor/spi.h"
#include "miscadmin.h"
#include "nodes/extensible.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/planner.h"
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
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"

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

/*
 * A flush moves rows from the buffer into DuckLake, so a reader must pair the
 * buffer with a DuckLake snapshot at least as new as the last flush. Inside a
 * transaction block the DuckLake snapshot is pinned by the first statement and
 * can be older.
 */
void
CheckSnapshotCoversFlush_Cpp(Oid relid) {
	if (!DuckDBManager::IsInitialized())
		return;
	auto *connection = DuckDBManager::Get().GetConnectionUnsafe();
	if (!connection || !connection->context->transaction.HasActiveTransaction())
		return;

	int64 flushed = ReadBufferState(relid).flushed_snapshot;
	auto &context = *connection->context;
	auto &catalog = duckdb::Catalog::GetCatalog(context, PGDUCKLAKE_DUCKDB_CATALOG);
	auto snapshot = duckdb::DuckLakeTransaction::Get(context, catalog).GetSnapshot();
	if ((int64)snapshot.snapshot_id < flushed)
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

/* ---- DELETE -------------------------------------------------------- */

struct VolatileDeleteState {
	CustomScanState css;
	Oid relid;
	/* PostgreSQL DELETEs on both buffer generations, or NIL when DuckDB also finds the buffered victims. */
	List *buffer_deletes;
	bool finished;
};

Node *VolatileDelete_CreateCustomScanState(CustomScan *cscan);
void VolatileDelete_BeginCustomScan(CustomScanState *node, EState *estate, int eflags);
TupleTableSlot *VolatileDelete_ExecCustomScan(CustomScanState *node);
void VolatileDelete_EndCustomScan(CustomScanState *node);
void VolatileDelete_ReScanCustomScan(CustomScanState *node);
void VolatileDelete_ExplainCustomScan(CustomScanState *node, List *ancestors, ExplainState *es);

CustomExecMethods volatile_delete_exec_methods = {
    .CustomName = "DuckLakeVolatileDelete",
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
    .CustomName = "DuckLakeVolatileDelete",
    .CreateCustomScanState = VolatileDelete_CreateCustomScanState,
};

Node *
VolatileDelete_CreateCustomScanState(CustomScan *cscan) {
	VolatileDeleteState *state = (VolatileDeleteState *)palloc0(sizeof(VolatileDeleteState));
	NodeSetTag(state, T_CustomScanState);
	state->css.methods = &volatile_delete_exec_methods;
	state->relid = (Oid)intVal((Node *)linitial(cscan->custom_private));
	state->buffer_deletes = (List *)lsecond(cscan->custom_private);
	return (Node *)state;
}

void
VolatileDelete_BeginCustomScan(CustomScanState *node, EState *estate, int eflags) {
	CustomScan *cscan = castNode(CustomScan, node->ss.ps.plan);
	node->custom_ps = list_make1(ExecInitNode((Plan *)linitial(cscan->custom_plans), estate, eflags));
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

TupleTableSlot *
VolatileDelete_ExecCustomScan(CustomScanState *node) {
	VolatileDeleteState *state = (VolatileDeleteState *)node;
	if (state->finished)
		return NULL;
	state->finished = true;

	/* The DuckDB child returns its plan instead of rows under EXPLAIN. */
	if (ActivePortal && ActivePortal->commandTag == CMDTAG_EXPLAIN)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("EXPLAIN ANALYZE of DELETE is not supported on a table with a volatile buffer")));

	/* Collect every victim before writing, so the scan never sees its own effects. */
	PlanState *child = (PlanState *)linitial(node->custom_ps);
	ArrayBuildState *file_rows = initArrayResult(INT8OID, CurrentMemoryContext, false);
	ArrayBuildState *buffer_rows = initArrayResult(INT8OID, CurrentMemoryContext, false);
	for (;;) {
		TupleTableSlot *slot = ExecProcNode(child);
		if (TupIsNull(slot))
			break;
		bool isnull;
		Datum file_row = slot_getattr(slot, 1, &isnull);
		if (!isnull)
			accumArrayResult(file_rows, file_row, false, INT8OID, CurrentMemoryContext);
		Datum buffer_row = slot_getattr(slot, 2, &isnull);
		if (!isnull)
			accumArrayResult(buffer_rows, buffer_row, false, INT8OID, CurrentMemoryContext);
	}

	VolatileBuffer buffer;
	if (!GetVolatileBuffer(state->relid, &buffer))
		elog(ERROR, "volatile buffer of relation %u disappeared", state->relid);

	/* A cached plan reaches here without the planner's locks. */
	LockRelationOid(state->relid, RowExclusiveLock);
	for (Oid data_relid : buffer.data_relid)
		LockRelationOid(data_relid, RowExclusiveLock);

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
	bool split = ((VolatileDeleteState *)node)->buffer_deletes != NIL;
	ExplainPropertyText("Buffered Rows", split ? "deleted by PostgreSQL" : "found by DuckDB", es);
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

PlannedStmt *
PlanVolatileDelete(Query *parse, int cursor_options, int target_rti, Oid relid, List *buffer_deletes) {
	if (parse->returningList != NIL)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("DELETE ... RETURNING is not supported on a table with a volatile buffer")));

#if PG_VERSION_NUM >= 160000
	ExecCheckPermissions(parse->rtable, parse->rteperminfos, true);
#else
	ExecCheckRTPerms(parse->rtable, true);
#endif

	/* Same FROM and WHERE as the DELETE, returning each victim's row id instead of removing it. */
	Var *file_row = makeVar(target_rti, kFileRowIdAttno, INT8OID, -1, InvalidOid, 0);
	Var *buffer_row = makeVar(target_rti, kBufferVidAttno, INT8OID, -1, InvalidOid, 0);
	parse->commandType = CMD_SELECT;
	parse->resultRelation = 0;
	bool in_from = false;
	ListCell *lc;
	foreach (lc, parse->jointree->fromlist) {
		Node *item = (Node *)lfirst(lc);
		in_from |= IsA(item, RangeTblRef) && ((RangeTblRef *)item)->rtindex == target_rti;
	}
	if (!in_from) {
		RangeTblRef *target = makeNode(RangeTblRef);
		target->rtindex = target_rti;
		parse->jointree->fromlist = lcons(target, parse->jointree->fromlist);
	}
	rt_fetch(target_rti, parse->rtable)->inFromCl = true;
	parse->targetList = list_make2(makeTargetEntry((Expr *)file_row, 1, pstrdup("file_row"), false),
	                               makeTargetEntry((Expr *)buffer_row, 2, pstrdup("buffer_row"), false));

	/* Buffered rows have no file row id, so this leaves DuckDB only the data files to scan. */
	if (buffer_deletes != NIL) {
		NullTest *in_file = makeNode(NullTest);
		in_file->arg = (Expr *)copyObjectImpl(file_row);
		in_file->nulltesttype = IS_NOT_NULL;
		in_file->argisrow = false;
		in_file->location = -1;
		parse->jointree->quals = make_and_qual(parse->jointree->quals, (Node *)in_file);
	}

	PlannedStmt *stmt = pgddb::PlanNode(parse, cursor_options, /*throw_error=*/true);
	ListCell *delete_cell;
	foreach (delete_cell, buffer_deletes) {
		PlannedStmt *buffer_delete = (PlannedStmt *)lfirst(delete_cell);
		stmt->relationOids = list_concat(stmt->relationOids, buffer_delete->relationOids);
		stmt->invalItems = list_concat(stmt->invalItems, buffer_delete->invalItems);
	}

	CustomScan *cscan = makeNode(CustomScan);
	cscan->methods = &volatile_delete_scan_methods;
	cscan->custom_plans = list_make1(stmt->planTree);
	cscan->custom_private = list_make2(makeInteger((int)relid), buffer_deletes);

	stmt->commandType = CMD_DELETE;
	stmt->planTree = (Plan *)cscan;
	return stmt;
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

void
CreateVolatileBuffer(Oid relid) {
	std::string table_name =
	    quote_qualified_identifier(get_namespace_name(get_rel_namespace(relid)), get_rel_name(relid));
	std::string suffix = std::to_string(relid);
	std::string data_names[] = {"ducklake.volatile_data_" + suffix + "_0", "ducklake.volatile_data_" + suffix + "_1"};
	std::string delete_names[] = {"ducklake.volatile_delete_" + suffix + "_0",
	                              "ducklake.volatile_delete_" + suffix + "_1"};

	SpiExec("CREATE TABLE " + data_names[0] + " (LIKE " + table_name + ", " + kVidColumn + " bigserial) USING heap",
	        SPI_OK_UTILITY);
	/* Both generations draw row ids from one sequence, so an id names a row in either. */
	SpiExec("CREATE TABLE " + data_names[1] + " (LIKE " + data_names[0] + " INCLUDING DEFAULTS) USING heap",
	        SPI_OK_UTILITY);
	for (auto &name : delete_names)
		SpiExec("CREATE TABLE " + name + " (row_id bigint PRIMARY KEY) USING heap", SPI_OK_UTILITY);
	SpiExec("INSERT INTO ducklake.volatile_buffer (relid) VALUES (" + suffix + ")", SPI_OK_INSERT);

	std::string roles;
	for (const char *role : {superuser_role, writer_role, reader_role}) {
		if (role && role[0] != '\0' && OidIsValid(get_role_oid(role, true)))
			roles += std::string(roles.empty() ? "" : ", ") + quote_identifier(role);
	}
	if (!roles.empty()) {
		SpiExec("GRANT ALL ON " + data_names[0] + ", " + data_names[1] + ", " + delete_names[0] + ", " +
		            delete_names[1] + " TO " + roles,
		        SPI_OK_UTILITY);
		SpiExec("GRANT ALL ON SEQUENCE " + data_names[0] + "_" + kVidColumn + "_seq TO " + roles, SPI_OK_UTILITY);
	}

	VolatileBuffer buffer;
	if (!GetVolatileBuffer(relid, &buffer))
		elog(ERROR, "could not create volatile buffer for relation %u", relid);
	ObjectAddress table = {RelationRelationId, relid, 0};
	for (Oid buffer_relid :
	     {buffer.data_relid[0], buffer.data_relid[1], buffer.delete_relid[0], buffer.delete_relid[1]}) {
		ObjectAddress buffer_table = {RelationRelationId, buffer_relid, 0};
		recordDependencyOn(&buffer_table, &table, DEPENDENCY_INTERNAL);
	}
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

void
RejectVolatileBufferAlter(Oid relid) {
	VolatileBuffer buffer;
	if (GetVolatileBuffer(relid, &buffer))
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("ALTER TABLE is not supported on a table with a volatile buffer")));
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

	if (parse->commandType != CMD_DELETE)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("UPDATE and MERGE are not supported on a table with a volatile buffer")));

	/* A DELETE that reads only its target is split: PostgreSQL deletes buffered rows, DuckDB scans the files. */
	List *buffer_deletes = NIL;
	if (postgres_can_evaluate && list_length(parse->rtable) == 1 && !parse->hasSubLinks && parse->cteList == NIL &&
	    parse->returningList == NIL) {
		for (Oid data_relid : buffer.data_relid)
			buffer_deletes = lappend(buffer_deletes,
			                         PlanBufferDelete(parse, query_string, cursor_options, bound_params, data_relid));
	}

	return PlanVolatileDelete(parse, cursor_options, parse->resultRelation, rte->relid, buffer_deletes);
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

void
CommitDuckDB() {
	auto *connection = DuckDBManager::Get().GetConnection();
	if (connection->context->transaction.HasActiveTransaction())
		DuckDBQueryOrThrow(*connection, "COMMIT");
}

/* Stage the frozen tombstones and rows in a new DuckDB transaction; data files are written here. */
void
WriteFrozenBuffer(Oid relid, Oid frozen_data, Oid frozen_delete, bool has_deletes, bool has_rows) {
	auto *connection = DuckDBManager::Get().GetConnection(/*force_transaction=*/true);
	std::string lake_table = pgddb_relation_name(relid);

	std::string columns;
	Relation rel = table_open(relid, NoLock);
	TupleDesc desc = RelationGetDescr(rel);
	for (int i = 0; i < desc->natts; i++) {
		Form_pg_attribute attr = TupleDescAttr(desc, i);
		if (!attr->attisdropped)
			columns += std::string(columns.empty() ? "" : ", ") + quote_identifier(NameStr(attr->attname));
	}
	table_close(rel, NoLock);

	if (has_deletes)
		DuckDBQueryOrThrow(*connection, "DELETE FROM " + lake_table + " WHERE rowid IN (SELECT row_id FROM " +
		                                    pgddb_relation_name(frozen_delete) + ")");
	if (has_rows)
		DuckDBQueryOrThrow(*connection, "INSERT INTO " + lake_table + " (" + columns + ") SELECT " + columns +
		                                    " FROM " + pgddb_relation_name(frozen_data));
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
	WriteFrozenBuffer(relid, frozen_data, frozen_delete, deletes > 0, rows > 0);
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
		DuckDBQueryOrThrow("ROLLBACK");
		WriteFrozenBuffer(relid, frozen_data, frozen_delete, final_deletes > 0, final_rows > 0);
	}
	/* Commit now: the snapshot id is assigned at commit and readers compare against it. */
	CommitDuckDB();

	SpiExec(R"(
		UPDATE ducklake.volatile_buffer
		SET flushed_snapshot = (SELECT max(snapshot_id) FROM ducklake.ducklake_snapshot)
		WHERE relid = )" +
	            std::to_string(relid),
	        SPI_OK_UPDATE);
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
