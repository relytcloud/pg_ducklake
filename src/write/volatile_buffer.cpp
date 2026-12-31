#include "pgducklake/write/volatile_buffer.hpp"
#include "pgducklake/catalog/ducklake_table.hpp"
#include "pgducklake/catalog/metadata_schema.hpp"
#include "pgducklake/constants.hpp"
#include "pgducklake/guc.hpp"
#include "pgducklake/planner/planner.hpp"
#include "pgducklake/types/ducklake_types.hpp"
#include "pgducklake/worker/duckdb_worker.hpp"

#include <initializer_list>

#include <duckdb/common/sql_identifier.hpp>
#include <storage/ducklake_position_bitmap.hpp>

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

#include "pgducklake/planner/ruleutils.h"
}

#include "pgducklake/pg/cpp_wrapper.hpp"

namespace pgducklake {

namespace {

constexpr const char *kVidColumn = "__ducklake_vid";
constexpr const char *kRegistry = "volatile_buffer";

/* DuckLake virtual columns the read subquery passes through; NULL for buffered rows. */
constexpr const char *kVirtualColumns[] = {"rowid", "snapshot_id", "filename", "file_row_number", "file_index"};

/* DuckLake virtual columns that name a row of a data file. */
constexpr const char *kFileIdColumnName = "ducklake_file_id";
constexpr const char *kFilePositionColumnName = "file_row_number";

/*
 * A DELETE finds its victims with a DuckDB SELECT over the target, which needs a
 * way to name each row. The read subquery exports the data file id, the row's
 * position in that file and the buffer row id under these system column names
 * so the SELECT can reference them as ordinary Vars of the target relation.
 */
constexpr AttrNumber kFileIdAttno = SelfItemPointerAttributeNumber;        /* "ctid" */
constexpr AttrNumber kFilePositionAttno = MinTransactionIdAttributeNumber; /* "xmin" */
constexpr AttrNumber kBufferVidAttno = TableOidAttributeNumber;            /* "tableoid" */

/* A relation of the ducklake schema, as PostgreSQL SQL. */
char *
QualifiedName(const char *name) {
	return quote_qualified_identifier(PGDUCKLAKE_PG_SCHEMA, name);
}

char *
QualifiedBufferName(Oid relid) {
	return QualifiedName(get_rel_name(relid));
}

bool
HasNoBlocks(Oid relid) {
	Relation rel = table_open(relid, AccessShareLock);
	bool empty = RelationGetNumberOfBlocks(rel) == 0;
	table_close(rel, AccessShareLock);
	return empty;
}

void
SpiExec(const char *query, int expected) {
	int ret = SPI_exec(query, 0);
	if (ret != expected)
		elog(ERROR, "SPI_exec failed: %s: %s", SPI_result_code_string(ret), query);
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

/* The DuckLake snapshot this transaction reads, once the worker holds a transaction for it. */
bool
PinnedSnapshot(int64 *snapshot_id) {
	if (WorkerTransactionOpen()) {
		auto result = QueryInWorker("SELECT id FROM ducklake_current_snapshot('" PGDUCKLAKE_DUCKDB_CATALOG "')");
		*snapshot_id = result->Fetch()->GetValue(0, 0).GetValue<int64_t>();
		return true;
	}
	return false;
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

} // namespace

/*
 * A table with a volatile buffer reads as its data files plus the buffered rows
 * of both generations. The worker hides the tombstoned rows of each data file
 * (PgDuckLakeMetadataManager::AddPositionDeletes).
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
		appendStringInfo(&columns, "%s, ", duckdb::SQLIdentifier::ToString(NameStr(attr->attname)).c_str());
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
	appendStringInfo(&buf, "(SELECT %s%s AS ctid, %s AS xmin, NULL::BIGINT AS tableoid%s FROM %s", columns.data,
	                 kFileIdColumnName, kFilePositionColumnName, file_extra.data, pgducklake_relation_name(relid));
	for (Oid data_relid : buffer.data_relid) {
		if (!HasNoBlocks(data_relid))
			appendStringInfo(&buf, " UNION ALL SELECT %sNULL, NULL, %s%s FROM %s", columns.data, kVidColumn,
			                 buffer_extra.data, pgducklake_relation_name(data_relid));
	}
	appendStringInfoChar(&buf, ')');
	return buf.data;
}

namespace {

/* ---- DELETE, UPDATE, MERGE ----------------------------------------- */

/* What a row of the DuckDB SELECT behind an UPDATE or MERGE asks for. */
enum VolatileAction { kActionNone = 0, kActionUpdate = 1, kActionDelete = 2, kActionInsert = 3 };

/* Columns of that SELECT that precede the new row's values. */
constexpr int kFileIdColumn = 0;
constexpr int kFilePositionColumn = 1;
constexpr int kBufferRowColumn = 2;
constexpr int kActionColumn = 3;
constexpr int kFirstValueColumn = 4;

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
SpiExecWithIds(const char *query, Datum ids, int expected) {
	Oid argtypes[1] = {INT8ARRAYOID};
	Datum args[1] = {ids};
	int ret = SPI_execute_with_args(query, 1, argtypes, args, NULL, false, 0);
	if (ret != expected)
		elog(ERROR, "SPI_execute failed: %s: %s", SPI_result_code_string(ret), query);
	return SPI_processed;
}

/* Runs a read-only query on the latest committed state instead of the transaction's snapshot. */
void
SpiQueryLatest(const char *query, int nargs, Oid *argtypes, Datum *args) {
	SPIPlanPtr plan = SPI_prepare(query, nargs, argtypes);
	if (!plan)
		elog(ERROR, "SPI_prepare failed: %s: %s", SPI_result_code_string(SPI_result), query);
	Snapshot snapshot = RegisterSnapshot(GetLatestSnapshot());
	int ret = SPI_execute_snapshot(plan, args, NULL, snapshot, InvalidSnapshot, true, false, 0);
	UnregisterSnapshot(snapshot);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_execute failed: %s: %s", SPI_result_code_string(ret), query);
}

/* A row of a data file. */
struct FilePosition {
	int64 file_id;
	int64 position;
};

struct FilePositions {
	FilePosition *items;
	uint64 count;
	uint64 capacity;
	/* A victim that is not in a data file, e.g. an inlined row. */
	bool outside_file;
};

void
AddFilePosition(FilePositions *victims, int64 file_id, int64 position) {
	if (file_id < 0) {
		victims->outside_file = true;
		return;
	}
	if (victims->count == victims->capacity) {
		victims->capacity = Max(victims->capacity * 2, 1024);
		Size size = victims->capacity * sizeof(FilePosition);
		victims->items = victims->items ? (FilePosition *)repalloc_huge(victims->items, size)
		                                : (FilePosition *)MemoryContextAllocHuge(CurrentMemoryContext, size);
	}
	victims->items[victims->count++] = {file_id, position};
}

int
CompareFilePosition(const void *a, const void *b) {
	const FilePosition *left = (const FilePosition *)a;
	const FilePosition *right = (const FilePosition *)b;
	if (left->file_id != right->file_id)
		return left->file_id < right->file_id ? -1 : 1;
	return left->position < right->position ? -1 : left->position > right->position;
}

bytea *
SerializePositions_Cpp(const uint64_t *positions, uint64 count, uint64 *cardinality) {
	duckdb::idx_t distinct;
	auto bitmap = duckdb::DuckLakePositionBitmap::Serialize(positions, count, distinct);
	*cardinality = distinct;
	return cstring_to_text_with_len(bitmap.data(), bitmap.size());
}

HTAB *
MakeFilePositionSet() {
	HASHCTL ctl = {};
	ctl.keysize = sizeof(FilePosition);
	ctl.entrysize = sizeof(FilePosition);
	ctl.hcxt = CurrentMemoryContext;
	return hash_create("volatile buffer file rows", 1024, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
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
 * Tombstone rows of data files: one bitmap per file is merged into the active
 * slot, in file order so that concurrent writers cannot deadlock. A row another
 * transaction tombstoned meanwhile fails the merge. Returns the number of rows.
 * Caller must have an active SPI connection.
 */
uint64
AddTombstones(Oid relid, Oid delete_relid, FilePositions *victims) {
	if (victims->outside_file)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("cannot modify rows of \"%s\" that are not in a data file", get_rel_name(relid)),
		                errhint("Run ducklake.flush_inlined_data() on the table first.")));
	if (victims->count == 0)
		return 0;

	qsort(victims->items, victims->count, sizeof(FilePosition), CompareFilePosition);
	uint64_t *positions = (uint64_t *)MemoryContextAllocHuge(CurrentMemoryContext, victims->count * sizeof(uint64_t));
	ArrayBuildState *file_ids = initArrayResult(INT8OID, CurrentMemoryContext, false);
	ArrayBuildState *row_counts = initArrayResult(INT4OID, CurrentMemoryContext, false);
	ArrayBuildState *bitmaps = initArrayResult(BYTEAOID, CurrentMemoryContext, false);
	uint64 rows = 0;
	int files = 0;
	for (uint64 begin = 0; begin < victims->count;) {
		int64 file_id = victims->items[begin].file_id;
		uint64 end = begin;
		for (; end < victims->count && victims->items[end].file_id == file_id; end++)
			positions[end - begin] = (uint64_t)victims->items[end].position;
		uint64 cardinality;
		bytea *bitmap = InvokeCPPFunc(SerializePositions_Cpp, positions, end - begin, &cardinality);
		accumArrayResult(file_ids, Int64GetDatum(file_id), false, INT8OID, CurrentMemoryContext);
		accumArrayResult(row_counts, Int32GetDatum((int32)cardinality), false, INT4OID, CurrentMemoryContext);
		accumArrayResult(bitmaps, PointerGetDatum(bitmap), false, BYTEAOID, CurrentMemoryContext);
		rows += cardinality;
		files++;
		begin = end;
	}

	Oid argtypes[3] = {INT8ARRAYOID, INT4ARRAYOID, BYTEAARRAYOID};
	Datum args[3] = {makeArrayResult(file_ids, CurrentMemoryContext), makeArrayResult(row_counts, CurrentMemoryContext),
	                 makeArrayResult(bitmaps, CurrentMemoryContext)};
	const char *upsert = psprintf(R"(
		INSERT INTO %s AS t
		SELECT * FROM unnest($1, $2, $3) ORDER BY 1
		ON CONFLICT (data_file_id) DO UPDATE
		SET positions = ducklake._merge_roaring_bitmap(t.positions, EXCLUDED.positions, true),
		    row_count = t.row_count + EXCLUDED.row_count)",
	                              QualifiedBufferName(delete_relid));
	int ret = SPI_execute_with_args(upsert, 3, argtypes, args, NULL, false, 0);
	if (ret != SPI_OK_INSERT)
		elog(ERROR, "SPI_execute failed: %s: %s", SPI_result_code_string(ret), upsert);

	/* The tombstone rows are locked now: a compaction either sees them or has already replaced the files. */
	SpiQueryLatest(psprintf(R"(
		SELECT 1 FROM %s.ducklake_data_file
		WHERE data_file_id = ANY($1) AND end_snapshot IS NULL)",
	                        MetadataSchemaIdentifier()),
	               1, argtypes, args);
	if (SPI_processed != (uint64)files)
		ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
		                errmsg("could not serialize access due to concurrent update"),
		                errdetail("A data file of \"%s\" was rewritten.", get_rel_name(relid)),
		                errhint("Retry the transaction.")));
	return rows;
}

/*
 * UPDATE and MERGE: the child returns, per affected row, the old version's row
 * id, an action and the new version. Old versions are removed like a DELETE
 * does and new versions are inserted into the buffer.
 */
uint64
ExecVolatileRowChanges(VolatileDeleteState *state, PlanState *child, const VolatileBuffer &buffer) {
	Tuplestorestate *rows = tuplestore_begin_heap(false, false, work_mem);
	FilePositions file_rows = {};
	ArrayBuildState *buffer_rows = initArrayResult(INT8OID, CurrentMemoryContext, false);
	HTAB *seen_file_rows = MakeFilePositionSet();
	HTAB *seen_buffer_rows = MakeRowIdSet();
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
			FilePosition file_row = {DatumGetInt64(slot_getattr(slot, kFileIdColumn + 1, &in_buffer)),
			                         DatumGetInt64(slot_getattr(slot, kFilePositionColumn + 1, &isnull))};
			int64 buffer_row = in_buffer ? DatumGetInt64(slot_getattr(slot, kBufferRowColumn + 1, &isnull)) : 0;
			bool found;
			if (in_buffer)
				hash_search(seen_buffer_rows, &buffer_row, HASH_ENTER, &found);
			else
				hash_search(seen_file_rows, &file_row, HASH_ENTER, &found);
			if (found) {
				/* A join matched the row more than once; UPDATE applies one match like PostgreSQL. */
				affected_twice = true;
				continue;
			}
			if (in_buffer)
				accumArrayResult(buffer_rows, Int64GetDatum(buffer_row), false, INT8OID, CurrentMemoryContext);
			else
				AddFilePosition(&file_rows, file_row.file_id, file_row.position);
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
	uint64 removed = AddTombstones(state->relid, buffer.delete_relid[active], &file_rows);
	Datum buffer_ids = makeArrayResult(buffer_rows, CurrentMemoryContext);
	for (Oid data_relid : buffer.data_relid)
		removed +=
		    SpiExecWithIds(psprintf("DELETE FROM %s WHERE %s = ANY($1)", QualifiedBufferName(data_relid), kVidColumn),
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
	FilePositions file_rows = {};
	ArrayBuildState *buffer_rows = initArrayResult(INT8OID, CurrentMemoryContext, false);
	for (;;) {
		TupleTableSlot *slot = ExecProcNode(child);
		if (TupIsNull(slot))
			break;
		bool isnull;
		Datum file_id = slot_getattr(slot, kFileIdColumn + 1, &isnull);
		if (!isnull)
			AddFilePosition(&file_rows, DatumGetInt64(file_id),
			                DatumGetInt64(slot_getattr(slot, kFilePositionColumn + 1, &isnull)));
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
	processed += AddTombstones(state->relid, buffer.delete_relid[ActiveSlot(state->relid)], &file_rows);
	if (state->buffer_deletes == NIL) {
		Datum vids = makeArrayResult(buffer_rows, CurrentMemoryContext);
		for (Oid data_relid : buffer.data_relid)
			processed += SpiExecWithIds(
			    psprintf("DELETE FROM %s WHERE %s = ANY($1)", QualifiedBufferName(data_relid), kVidColumn), vids,
			    SPI_OK_DELETE);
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

/* Names of the buffer's relations, all in the ducklake schema. */
char *
BufferTableName(const char *kind, Oid relid, int slot) {
	return psprintf("volatile_%s_%u_%d", kind, relid, slot);
}

char *
VidSequenceName(Oid relid) {
	return psprintf("volatile_vid_%u", relid);
}

/* The buffer's relations belong to the table: they are dropped with it and readable by the DuckLake roles. */
void
AttachToTable(Oid relid, List *names, bool sequence) {
	StringInfoData roles;
	initStringInfo(&roles);
	for (const char *role : {superuser_role, writer_role, reader_role}) {
		if (role && role[0] != '\0' && OidIsValid(get_role_oid(role, true)))
			appendStringInfo(&roles, "%s%s", roles.len > 0 ? ", " : "", quote_identifier(role));
	}
	ObjectAddress table = {RelationRelationId, relid, 0};
	ListCell *lc;
	foreach (lc, names) {
		const char *name = (const char *)lfirst(lc);
		if (roles.len > 0)
			SpiExec(psprintf("GRANT ALL ON %s%s TO %s", sequence ? "SEQUENCE " : "", QualifiedName(name), roles.data),
			        SPI_OK_UTILITY);
		ObjectAddress object = {RelationRelationId, get_relname_relid(name, DucklakeNamespaceOid()), 0};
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
	StringInfoData columns;
	initStringInfo(&columns);
	List *dropped = NIL;
	Relation rel = table_open(relid, AccessShareLock);
	TupleDesc desc = RelationGetDescr(rel);
	for (int i = 0; i < desc->natts; i++) {
		Form_pg_attribute attr = TupleDescAttr(desc, i);
		if (attr->attisdropped) {
			dropped = lappend_int(dropped, attr->attnum);
			appendStringInfo(&columns, "__ducklake_dropped_%d int, ", attr->attnum);
			continue;
		}
		appendStringInfo(&columns, "%s %s", quote_identifier(NameStr(attr->attname)),
		                 format_type_with_typemod(attr->atttypid, attr->atttypmod));
		if (OidIsValid(attr->attcollation) && attr->attcollation != get_typcollation(attr->atttypid))
			appendStringInfo(&columns, " COLLATE %s", generate_collation_name(attr->attcollation));
		appendStringInfoString(&columns, attr->attnotnull ? " NOT NULL, " : ", ");
	}
	table_close(rel, AccessShareLock);

	const char *sequence = quote_literal_cstr(QualifiedName(VidSequenceName(relid)));
	List *names = list_make2(BufferTableName("data", relid, 0), BufferTableName("data", relid, 1));
	ListCell *lc;
	foreach (lc, names) {
		const char *table = QualifiedName((const char *)lfirst(lc));
		SpiExec(psprintf("CREATE TABLE %s (%s%s bigint NOT NULL DEFAULT nextval(%s)) USING heap", table, columns.data,
		                 kVidColumn, sequence),
		        SPI_OK_UTILITY);
		ListCell *dropped_cell;
		foreach (dropped_cell, dropped)
			SpiExec(psprintf("ALTER TABLE %s DROP COLUMN __ducklake_dropped_%d", table, lfirst_int(dropped_cell)),
			        SPI_OK_UTILITY);
	}
	AttachToTable(relid, names, false);
}

} // namespace

void
CreateVolatileBuffer(Oid relid) {
	char *sequence = VidSequenceName(relid);
	SpiExec(psprintf("CREATE SEQUENCE %s", QualifiedName(sequence)), SPI_OK_UTILITY);
	AttachToTable(relid, list_make1(sequence), true);
	CreateDataTables(relid);

	List *delete_names = list_make2(BufferTableName("delete", relid, 0), BufferTableName("delete", relid, 1));
	ListCell *lc;
	foreach (lc, delete_names) {
		const char *table = QualifiedName((const char *)lfirst(lc));
		SpiExec(psprintf(R"(
			CREATE TABLE %s (
				data_file_id bigint PRIMARY KEY,
				row_count integer NOT NULL,
				positions bytea NOT NULL
			) USING heap)",
		                 table),
		        SPI_OK_UTILITY);
		/* Bitmaps are compact already, and a merge reads the whole value. */
		SpiExec(psprintf("ALTER TABLE %s ALTER COLUMN positions SET STORAGE EXTERNAL", table), SPI_OK_UTILITY);
	}
	AttachToTable(relid, delete_names, false);

	SpiExec(psprintf("INSERT INTO ducklake.volatile_buffer (relid) VALUES (%u)", relid), SPI_OK_INSERT);
	CommandCounterIncrement();
}

void
TruncateVolatileBuffer(Oid relid) {
	VolatileBuffer buffer;
	if (!GetVolatileBuffer(relid, &buffer))
		return;
	SPI_connect();
	SpiExec(psprintf("TRUNCATE %s, %s, %s, %s", QualifiedBufferName(buffer.data_relid[0]),
	                 QualifiedBufferName(buffer.data_relid[1]), QualifiedBufferName(buffer.delete_relid[0]),
	                 QualifiedBufferName(buffer.delete_relid[1])),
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
	Expr *file_id = (Expr *)makeVar(rti, kFileIdAttno, INT8OID, -1, InvalidOid, 0);
	Expr *file_position = (Expr *)makeVar(rti, kFilePositionAttno, INT8OID, -1, InvalidOid, 0);
	Expr *buffer_row = (Expr *)makeVar(rti, kBufferVidAttno, INT8OID, -1, InvalidOid, 0);
	NullTest *in_file = makeNode(NullTest);
	in_file->arg = (Expr *)copyObjectImpl(file_id);
	in_file->nulltesttype = IS_NOT_NULL;
	in_file->location = -1;

	Relation rel = table_open(relid, NoLock);
	for (const char *name : {kFileIdColumnName, kFilePositionColumnName}) {
		if (IsUserColumnName(rel, name))
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			                errmsg("DELETE, UPDATE and MERGE are not supported on a table with a volatile buffer and a "
			                       "column named \"%s\"",
			                       name)));
	}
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
	parse->targetList = list_make3(makeTargetEntry(file_id, 1, pstrdup("file_id"), false),
	                               makeTargetEntry(file_position, 2, pstrdup("file_position"), false),
	                               makeTargetEntry(buffer_row, 3, pstrdup("buffer_row"), false));
	ListCell *output_cell;
	foreach (output_cell, outputs) {
		int resno = list_length(parse->targetList) + 1;
		parse->targetList = lappend(
		    parse->targetList, makeTargetEntry((Expr *)lfirst(output_cell), resno, psprintf("new_%d", resno), false));
	}

	PlannedStmt *stmt = pgducklake::PlanNode(parse, cursor_options, /*throw_error=*/true, /*duckdb_types=*/true);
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
}

namespace {

/* Count under the active snapshot, the one DuckDB's heap scans also use. */
int64
CountRows(Oid relid) {
	char *query = psprintf("SELECT count(*) FROM %s", QualifiedBufferName(relid));
	int ret = SPI_execute(query, true, 1);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_execute failed: %s: %s", SPI_result_code_string(ret), query);
	bool isnull;
	return DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull));
}

bool
HasRows(Oid relid) {
	char *query = psprintf("SELECT 1 FROM %s LIMIT 1", QualifiedBufferName(relid));
	int ret = SPI_execute(query, true, 1);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_execute failed: %s: %s", SPI_result_code_string(ret), query);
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
		SpiExec(psprintf("UPDATE ducklake.volatile_buffer SET generation = generation + 1 WHERE relid = %u", relid),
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
	if (WorkerTransactionOpen())
		CommitWorkerTransaction();
}

void
RunInOpenTransaction(const char *query) {
	QueryInWorker(query, /*user_sql=*/false, /*force_transaction=*/true);
}

/*
 * Stage the tombstones of the given slots (bit 0 and bit 1) and the given rows
 * in a new DuckDB transaction; delete files and data files are written here.
 */
void
WriteBuffer(Oid relid, const Oid *data_relids, int ndata, int delete_slots) {
	const char *lake_table = pgducklake_relation_name(relid);

	RunInOpenTransaction(psprintf("CALL pgducklake_flush_position_deletes(%s, %s, %u, %d)",
	                              duckdb::SQLString::ToString(get_namespace_name(get_rel_namespace(relid))).c_str(),
	                              duckdb::SQLString::ToString(get_rel_name(relid)).c_str(), relid, delete_slots));
	if (ndata == 0)
		return;

	/* The buffer's columns, not the table's: during ALTER TABLE the table is already altered. */
	StringInfoData columns;
	initStringInfo(&columns);
	Relation rel = table_open(data_relids[0], NoLock);
	TupleDesc desc = RelationGetDescr(rel);
	for (int i = 0; i < desc->natts - 1; i++) {
		Form_pg_attribute attr = TupleDescAttr(desc, i);
		if (!attr->attisdropped)
			appendStringInfo(&columns, "%s%s", columns.len > 0 ? ", " : "",
			                 duckdb::SQLIdentifier::ToString(NameStr(attr->attname)).c_str());
	}
	table_close(rel, NoLock);

	StringInfoData rows;
	initStringInfo(&rows);
	for (int i = 0; i < ndata; i++)
		appendStringInfo(&rows, "%sSELECT %s FROM %s", i > 0 ? " UNION ALL " : "", columns.data,
		                 pgducklake_relation_name(data_relids[i]));
	RunInOpenTransaction(psprintf("INSERT INTO %s (%s) %s", lake_table, columns.data, rows.data));
}

void
RecordFlush(Oid relid) {
	SpiExec(psprintf(R"(
		UPDATE ducklake.volatile_buffer
		SET flushed_snapshot = (SELECT max(snapshot_id) FROM %s.ducklake_snapshot)
		WHERE relid = %u)",
	                 MetadataSchemaIdentifier(), relid),
	        SPI_OK_UPDATE);
}

/* Flush both generations in the caller's transaction, holding the table exclusively until it ends. */
void
FlushVolatileBufferLocked_Cpp(Oid relid) {
	LockRelationOid(relid, AccessExclusiveLock);
	VolatileBuffer buffer;
	if (!GetVolatileBuffer(relid, &buffer))
		return;

	Oid data_relids[2];
	int ndata = 0;
	int delete_slots = 0;
	for (int slot = 0; slot < 2; slot++) {
		LockRelationOid(buffer.data_relid[slot], AccessExclusiveLock);
		LockRelationOid(buffer.delete_relid[slot], AccessExclusiveLock);
		if (!HasNoBlocks(buffer.data_relid[slot]))
			data_relids[ndata++] = buffer.data_relid[slot];
		if (!HasNoBlocks(buffer.delete_relid[slot]))
			delete_slots |= 1 << slot;
	}
	if (ndata == 0 && delete_slots == 0)
		return;

	PushActiveSnapshot(GetTransactionSnapshot());
	SPI_connect();
	CommitDuckDB();
	WriteBuffer(relid, data_relids, ndata, delete_slots);
	/* Commit now: the snapshot id is assigned at commit and readers compare against it. */
	CommitDuckDB();
	RecordFlush(relid);
	SpiExec(psprintf("TRUNCATE %s, %s, %s, %s", QualifiedBufferName(buffer.data_relid[0]),
	                 QualifiedBufferName(buffer.delete_relid[0]), QualifiedBufferName(buffer.data_relid[1]),
	                 QualifiedBufferName(buffer.delete_relid[1])),
	        SPI_OK_UTILITY);
	SPI_finish();
	PopActiveSnapshot();
}

/* A table with a volatile buffer keeps nothing inlined: its DML addresses rows by data file. */
void
FlushInlinedData_Cpp(Oid relid) {
	QueryInWorker(duckdb::StringUtil::Format(
	    "CALL ducklake_flush_inlined_data('%s', schema_name => %s, table_name => %s)", PGDUCKLAKE_DUCKDB_CATALOG,
	    duckdb::SQLString::ToString(get_namespace_name(get_rel_namespace(relid))),
	    duckdb::SQLString::ToString(get_rel_name(relid))));
}

void
DropBufferRelations(std::initializer_list<Oid> relids) {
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
	SpiExec(psprintf("DELETE FROM ducklake.volatile_buffer WHERE relid = %u", relid), SPI_OK_DELETE);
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
	WriteBuffer(relid, &frozen_data, rows > 0 ? 1 : 0, deletes > 0 ? 1 << frozen : 0);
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
		RollbackWorkerTransaction();
		WriteBuffer(relid, &frozen_data, final_rows > 0 ? 1 : 0, final_deletes > 0 ? 1 << frozen : 0);
	}
	/* Commit now: the snapshot id is assigned at commit and readers compare against it. */
	CommitDuckDB();

	RecordFlush(relid);
	SpiExec(psprintf("TRUNCATE %s, %s", QualifiedBufferName(frozen_data), QualifiedBufferName(frozen_delete)),
	        SPI_OK_UTILITY);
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
	if (!IsDucklakeRelation(rel))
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
		InvokeCPPFunc(FlushInlinedData_Cpp, relid);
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

namespace {

Datum
MergeRoaringBitmap_Cpp(bytea *existing, bytea *added, bool error_if_conflict) {
	bool intersects;
	auto merged = duckdb::DuckLakePositionBitmap::Union(
	    duckdb::const_data_ptr_cast(VARDATA_ANY(existing)), VARSIZE_ANY_EXHDR(existing),
	    duckdb::const_data_ptr_cast(VARDATA_ANY(added)), VARSIZE_ANY_EXHDR(added), intersects);
	if (intersects && error_if_conflict)
		return (Datum)0;
	return PointerGetDatum(cstring_to_text_with_len(merged.data(), merged.size()));
}

} // namespace

extern "C" {

/* ducklake._merge_roaring_bitmap(existing bytea, added bytea, error_if_conflict boolean) */
PG_FUNCTION_INFO_V1(ducklake_merge_roaring_bitmap);
Datum
ducklake_merge_roaring_bitmap(PG_FUNCTION_ARGS) {
	Datum merged =
	    InvokeCPPFunc(MergeRoaringBitmap_Cpp, PG_GETARG_BYTEA_PP(0), PG_GETARG_BYTEA_PP(1), PG_GETARG_BOOL(2));
	if (merged == (Datum)0)
		ereport(ERROR,
		        (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
		         errmsg("could not serialize access due to concurrent update"), errhint("Retry the transaction.")));
	PG_RETURN_DATUM(merged);
}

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
