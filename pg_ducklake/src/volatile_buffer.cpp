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

/* Snapshot id of the last flush as seen by the active snapshot, or -1. */
int64
ReadFlushedSnapshot(Oid relid) {
	Oid registry = get_relname_relid(kRegistry, DucklakeNamespaceOid());
	if (!OidIsValid(registry))
		return -1;

	bool pushed = !ActiveSnapshotSet();
	if (pushed)
		PushActiveSnapshot(GetTransactionSnapshot());

	SPI_connect();
	Oid argtypes[1] = {OIDOID};
	Datum args[1] = {ObjectIdGetDatum(relid)};
	int ret = SPI_execute_with_args("SELECT flushed_snapshot FROM ducklake.volatile_buffer WHERE relid = $1", 1,
	                                argtypes, args, NULL, true, 1);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_execute failed: %s", SPI_result_code_string(ret));
	int64 flushed = -1;
	if (SPI_processed > 0) {
		bool isnull;
		flushed = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull));
	}
	SPI_finish();

	if (pushed)
		PopActiveSnapshot();
	return flushed;
}

/*
 * A flush moves rows from the buffer into data files in one PostgreSQL
 * transaction, so a reader must pair the buffer it sees with a DuckLake snapshot
 * at least as new as the last flush it sees. Inside a transaction block the
 * DuckLake snapshot is pinned by the first statement and can be older.
 */
void
CheckSnapshotCoversFlush_Cpp(Oid relid) {
	if (!DuckDBManager::IsInitialized())
		return;
	auto *connection = DuckDBManager::Get().GetConnectionUnsafe();
	if (!connection || !connection->context->transaction.HasActiveTransaction())
		return;

	int64 flushed = ReadFlushedSnapshot(relid);
	if (flushed < 0)
		return;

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
 * files minus tombstoned rows, plus the buffered rows.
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
	if (!HasNoBlocks(buffer.delete_relid))
		appendStringInfo(&buf, " WHERE rowid NOT IN (SELECT row_id FROM %s)", pgddb_relation_name(buffer.delete_relid));
	if (!HasNoBlocks(buffer.data_relid))
		appendStringInfo(&buf, " UNION ALL SELECT %sNULL, %s%s FROM %s", columns.data, kVidColumn, buffer_extra.data,
		                 pgddb_relation_name(buffer.data_relid));
	appendStringInfoChar(&buf, ')');
	return buf.data;
}

/* ---- DELETE -------------------------------------------------------- */

struct VolatileDeleteState {
	CustomScanState css;
	Oid relid;
	/* PostgreSQL DELETE on the buffer, or NULL when DuckDB also finds the buffered victims. */
	PlannedStmt *buffer_delete;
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
	state->buffer_delete = (PlannedStmt *)lsecond(cscan->custom_private);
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

	uint64 processed = 0;
	if (state->buffer_delete) {
		/* A cached plan reaches here without the planner's lock. */
		LockRelationOid(buffer.data_relid, RowExclusiveLock);
		EState *estate = node->ss.ps.state;
		QueryDesc *desc = CreateQueryDesc(state->buffer_delete, "", GetActiveSnapshot(), InvalidSnapshot, None_Receiver,
		                                  estate->es_param_list_info, estate->es_queryEnv, 0);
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
	processed += SpiExecWithIds("INSERT INTO " + QualifiedBufferName(buffer.delete_relid) +
	                                " SELECT DISTINCT unnest($1) ON CONFLICT DO NOTHING",
	                            makeArrayResult(file_rows, CurrentMemoryContext), SPI_OK_INSERT);
	if (!state->buffer_delete)
		processed += SpiExecWithIds("DELETE FROM " + QualifiedBufferName(buffer.data_relid) + " WHERE " + kVidColumn +
		                                " = ANY($1)",
		                            makeArrayResult(buffer_rows, CurrentMemoryContext), SPI_OK_DELETE);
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
	bool split = ((VolatileDeleteState *)node)->buffer_delete != NULL;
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
PlanVolatileDelete(Query *parse, int cursor_options, int target_rti, Oid relid, PlannedStmt *buffer_delete) {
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
	if (buffer_delete) {
		NullTest *in_file = makeNode(NullTest);
		in_file->arg = (Expr *)copyObjectImpl(file_row);
		in_file->nulltesttype = IS_NOT_NULL;
		in_file->argisrow = false;
		in_file->location = -1;
		parse->jointree->quals = make_and_qual(parse->jointree->quals, (Node *)in_file);
	}

	PlannedStmt *stmt = pgddb::PlanNode(parse, cursor_options, /*throw_error=*/true);
	if (buffer_delete) {
		stmt->relationOids = list_concat(stmt->relationOids, buffer_delete->relationOids);
		stmt->invalItems = list_concat(stmt->invalItems, buffer_delete->invalItems);
	}

	CustomScan *cscan = makeNode(CustomScan);
	cscan->methods = &volatile_delete_scan_methods;
	cscan->custom_plans = list_make1(stmt->planTree);
	cscan->custom_private = list_make2(makeInteger((int)relid), buffer_delete);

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

	char name[NAMEDATALEN];
	snprintf(name, sizeof(name), "volatile_data_%u", relid);
	buffer->data_relid = get_relname_relid(name, nsp);
	if (!OidIsValid(buffer->data_relid))
		return false;
	snprintf(name, sizeof(name), "volatile_delete_%u", relid);
	buffer->delete_relid = get_relname_relid(name, nsp);
	return OidIsValid(buffer->delete_relid);
}

void
CreateVolatileBuffer(Oid relid) {
	std::string table_name =
	    quote_qualified_identifier(get_namespace_name(get_rel_namespace(relid)), get_rel_name(relid));
	std::string data_name = "ducklake.volatile_data_" + std::to_string(relid);
	std::string delete_name = "ducklake.volatile_delete_" + std::to_string(relid);

	SpiExec("CREATE TABLE " + data_name + " (LIKE " + table_name + ", " + kVidColumn + " bigserial) USING heap",
	        SPI_OK_UTILITY);
	SpiExec("CREATE TABLE " + delete_name + " (row_id bigint PRIMARY KEY) USING heap", SPI_OK_UTILITY);

	std::string roles;
	for (const char *role : {superuser_role, writer_role, reader_role}) {
		if (role && role[0] != '\0' && OidIsValid(get_role_oid(role, true)))
			roles += std::string(roles.empty() ? "" : ", ") + quote_identifier(role);
	}
	if (!roles.empty()) {
		SpiExec("GRANT ALL ON " + data_name + ", " + delete_name + " TO " + roles, SPI_OK_UTILITY);
		SpiExec("GRANT ALL ON SEQUENCE " + data_name + "_" + kVidColumn + "_seq TO " + roles, SPI_OK_UTILITY);
	}

	VolatileBuffer buffer;
	if (!GetVolatileBuffer(relid, &buffer))
		elog(ERROR, "could not create volatile buffer for relation %u", relid);
	ObjectAddress table = {RelationRelationId, relid, 0};
	for (Oid buffer_relid : {buffer.data_relid, buffer.delete_relid}) {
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
	SpiExec("TRUNCATE " + QualifiedBufferName(buffer.data_relid) + ", " + QualifiedBufferName(buffer.delete_relid),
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
	Relation buffer_rel = table_open(buffer.data_relid, RowExclusiveLock);
#if PG_VERSION_NUM >= 160000
	getRTEPermissionInfo(parse->rteperminfos, rte)->relid = buffer.data_relid;
#endif
	rte->relid = buffer.data_relid;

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
	PlannedStmt *buffer_delete = NULL;
	if (postgres_can_evaluate && list_length(parse->rtable) == 1 && !parse->hasSubLinks && parse->cteList == NIL &&
	    parse->returningList == NIL)
		buffer_delete = PlanBufferDelete(parse, query_string, cursor_options, bound_params, buffer.data_relid);

	return PlanVolatileDelete(parse, cursor_options, parse->resultRelation, rte->relid, buffer_delete);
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

	stmt->relation = makeRangeVar(pstrdup(PGDUCKLAKE_PG_SCHEMA), get_rel_name(buffer.data_relid), -1);
	return true;
}

void
InitVolatileBuffer() {
	RegisterCustomScanMethods(&volatile_delete_scan_methods);
	Register_pgddb_query_relation(VolatileQueryRelation);
}

} // namespace pgducklake

namespace {

/* Whether the table already overrides data_inlining_row_limit to 0. */
bool
InliningIsDisabled(const char *schema_name, const char *table_name) {
	Oid argtypes[2] = {TEXTOID, TEXTOID};
	Datum args[2] = {CStringGetTextDatum(schema_name), CStringGetTextDatum(table_name)};
	int ret = SPI_execute_with_args(R"(
		SELECT 1
		FROM ducklake.ducklake_metadata m
		JOIN ducklake.ducklake_table t ON m.scope_id = t.table_id
		JOIN ducklake.ducklake_schema s ON t.schema_id = s.schema_id
		WHERE m.key = 'data_inlining_row_limit' AND m.scope = 'table' AND m.value = '0'
		  AND s.schema_name = $1 AND t.table_name = $2
		  AND t.end_snapshot IS NULL AND s.end_snapshot IS NULL
		)",
	                                2, argtypes, args, NULL, false, 1);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_execute failed: %s", SPI_result_code_string(ret));
	return SPI_processed > 0;
}

bool
SpiExists(const std::string &query) {
	int ret = SPI_exec(query.c_str(), 1);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_exec failed: %s: %s", SPI_result_code_string(ret), query.c_str());
	return SPI_processed > 0;
}

void
CommitDuckDB() {
	auto *connection = pgducklake::DuckDBManager::Get().GetConnection();
	if (connection->context->transaction.HasActiveTransaction())
		pgducklake::DuckDBQueryOrThrow(*connection, "COMMIT");
}

} // namespace

extern "C" {

/*
 * ducklake.flush_volatile_buffer(regclass): move buffered rows into data files
 * and tombstones into delete files, as one DuckLake snapshot. Holds an ACCESS
 * EXCLUSIVE lock so no reader can pair the old buffer with the new snapshot.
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

	LockRelationOid(relid, AccessExclusiveLock);
	LockRelationOid(buffer.data_relid, AccessExclusiveLock);
	LockRelationOid(buffer.delete_relid, AccessExclusiveLock);

	const char *schema_name = get_namespace_name(get_rel_namespace(relid));
	const char *table_name = get_rel_name(relid);
	std::string lake_table = pgddb_relation_name(relid);
	std::string data_table = pgducklake::QualifiedBufferName(buffer.data_relid);
	std::string delete_table = pgducklake::QualifiedBufferName(buffer.delete_relid);

	/* Rows committed while waiting for the locks are newer than the statement's snapshot. */
	PushActiveSnapshot(GetTransactionSnapshot());
	SPI_connect();

	bool has_rows = SpiExists("SELECT 1 FROM " + data_table + " LIMIT 1");
	bool has_deletes = SpiExists("SELECT 1 FROM " + delete_table + " LIMIT 1");
	if (has_rows || has_deletes) {
		/* Each step below must see the previous one committed in DuckLake. */
		CommitDuckDB();
		auto *connection = pgducklake::DuckDBManager::Get().GetConnection(/*force_transaction=*/true);
		if (!InliningIsDisabled(schema_name, table_name)) {
			pgducklake::DuckDBQueryOrThrow(
			    *connection,
			    duckdb::StringUtil::Format("CALL ducklake_set_option(" PGDUCKLAKE_DUCKDB_CATALOG_QUOTED
			                               ", 'data_inlining_row_limit', 0, schema => %s, table_name => %s)",
			                               duckdb::KeywordHelper::WriteQuoted(schema_name),
			                               duckdb::KeywordHelper::WriteQuoted(table_name)));
			CommitDuckDB();
			connection = pgducklake::DuckDBManager::Get().GetConnection(/*force_transaction=*/true);
		}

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
			pgducklake::DuckDBQueryOrThrow(*connection, "DELETE FROM " + lake_table +
			                                                " WHERE rowid IN (SELECT row_id FROM " +
			                                                pgddb_relation_name(buffer.delete_relid) + ")");
		if (has_rows)
			pgducklake::DuckDBQueryOrThrow(*connection, "INSERT INTO " + lake_table + " (" + columns + ") SELECT " +
			                                                columns + " FROM " +
			                                                pgddb_relation_name(buffer.data_relid));
		/* Commit now: the snapshot id is assigned at commit and readers compare against it. */
		CommitDuckDB();

		Oid argtypes[1] = {OIDOID};
		Datum args[1] = {ObjectIdGetDatum(relid)};
		int ret = SPI_execute_with_args(R"(
			INSERT INTO ducklake.volatile_buffer (relid, flushed_snapshot)
			SELECT $1, max(snapshot_id) FROM ducklake.ducklake_snapshot
			ON CONFLICT (relid) DO UPDATE SET flushed_snapshot = EXCLUDED.flushed_snapshot
			)",
		                                1, argtypes, args, NULL, false, 0);
		if (ret != SPI_OK_INSERT)
			elog(ERROR, "SPI_execute failed: %s", SPI_result_code_string(ret));

		/* DELETE, not TRUNCATE: older snapshots must keep seeing the rows they pair with an older DuckLake snapshot. */
		pgducklake::SpiExec("DELETE FROM " + data_table, SPI_OK_DELETE);
		pgducklake::SpiExec("DELETE FROM " + delete_table, SPI_OK_DELETE);
	}

	SPI_finish();
	PopActiveSnapshot();
	PG_RETURN_VOID();
}

} // extern "C"
