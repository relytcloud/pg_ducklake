/* PostgreSQL-backed DuckLake metadata manager: DuckDB metadata requests -> SQL on ducklake_* tables. */

#include "pgducklake/catalog_sync.hpp"
#include "pgducklake/constants.hpp"
#include "pgducklake/duckdb_manager.hpp"
#include "pgducklake/duckdb_worker.hpp"
#include "pgducklake/guc.hpp"
#include "pgducklake/metadata_schema.hpp"
#include "pgducklake/pgducklake_metadata_manager.hpp"

#include <cstring>
#include <optional>
#include <unordered_map>

#include "pgddb/pg/interrupts.hpp"
#include "pgddb/pgddb_types.hpp"
#include "pgddb/pgddb_utils.hpp"
#include "pgddb/worker/duckdb_worker.hpp"
#include "pgddb/worker/worker_protocol.hpp"

#include <common/ducklake_util.hpp>
#include <duckdb/common/allocator.hpp>
#include <duckdb/common/enums/statement_type.hpp>
#include <duckdb/common/exception.hpp>
#include <duckdb/common/string_util.hpp>
#include <duckdb/common/types.hpp>
#include <duckdb/common/types/column/column_data_collection.hpp>
#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/common/types/value.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/parser/keyword_helper.hpp>
#include <storage/ducklake_catalog.hpp>
#include <storage/ducklake_table_entry.hpp>

#include <mutex>

extern "C" {
#include "postgres.h"

#include "access/detoast.h"
#include "access/genam.h"
#include "access/htup_details.h"
#include "access/skey.h"
#include "access/table.h"
#include "access/xact.h"
#include "catalog/pg_class.h"
#include "catalog/pg_namespace.h"
#include "catalog/pg_type.h"
#include "executor/spi.h"
#include "tcop/pquery.h"
#include "utils/builtins.h"
#include "utils/elog.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/portal.h"
#include "utils/resowner.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
}

// pgddb_process_lock.hpp transitively pulls postgres.h, so it follows the PG header block.
#include "pgddb/pgddb_process_lock.hpp"

namespace pgducklake {
static duckdb::StatementType
ConvertSPIResultToDuckStatementType(int result) {
	switch (result) {
	case SPI_OK_UTILITY:
		return duckdb::StatementType::EXECUTE_STATEMENT;
	case SPI_OK_SELECT:
	case SPI_OK_SELINTO:
		return duckdb::StatementType::SELECT_STATEMENT;
	case SPI_OK_INSERT:
	case SPI_OK_INSERT_RETURNING:
		return duckdb::StatementType::INSERT_STATEMENT;
	case SPI_OK_DELETE:
	case SPI_OK_DELETE_RETURNING:
		return duckdb::StatementType::DELETE_STATEMENT;
	case SPI_OK_UPDATE:
	case SPI_OK_UPDATE_RETURNING:
		return duckdb::StatementType::UPDATE_STATEMENT;
	default:
		return duckdb::StatementType::INVALID_STATEMENT;
	}
}

static duckdb::unique_ptr<duckdb::QueryResult>
CreateEmptyResult(duckdb::StatementType type) {
	duckdb::vector<duckdb::Identifier> names;
	duckdb::StatementProperties properties;
	duckdb::ClientProperties client_properties;
	auto &allocator = duckdb::Allocator::DefaultAllocator();
	auto empty_collection = duckdb::make_uniq<duckdb::ColumnDataCollection>(allocator);
	return duckdb::make_uniq<duckdb::QueryResult>(type, properties, names, std::move(empty_collection),
	                                              client_properties);
}

/*
 * SPI_finish() and PopActiveSnapshot() cannot ereport (spi.c, snapmgr.c), so these destructors
 * are safe to run while a C++ exception unwinds. Acquisition goes through PostgresFunctionGuard
 * because SPI_connect() and GetTransactionSnapshot() can.
 * Two objects rather than one: a destructor runs only for a fully constructed object, so a
 * failed snapshot push still releases the SPI connection.
 */
struct SpiConnectionScope {
	SpiConnectionScope() {
		PostgresFunctionGuard(SPI_connect);
	}
	~SpiConnectionScope() {
		SPI_finish();
	}
	SpiConnectionScope(const SpiConnectionScope &) = delete;
	SpiConnectionScope &operator=(const SpiConnectionScope &) = delete;
};

struct ActiveSnapshotScope {
	ActiveSnapshotScope() {
		Snapshot snapshot = PostgresFunctionGuard(GetTransactionSnapshot);
		PostgresFunctionGuard(PushActiveSnapshot, snapshot);
	}
	~ActiveSnapshotScope() {
		PopActiveSnapshot();
	}
	ActiveSnapshotScope(const ActiveSnapshotScope &) = delete;
	ActiveSnapshotScope &operator=(const ActiveSnapshotScope &) = delete;
};

/*
 * Catch PG ERRORs in a subtransaction: a bare longjmp catch leaks
 * ActiveSnapshot/executor resources. CurrentResourceOwner must be restored by
 * hand after release/rollback; the GUC nest level stays outside the subxact.
 */
static bool
RunInSubtransaction(void (*run)(void *), void *arg, duckdb::string &error_message, bool table_read) {
	MemoryContext old_context = CurrentMemoryContext;
	ResourceOwner old_owner = CurrentResourceOwner;
	bool had_error = false;

	/* GUC_ACTION_SAVE, not SetConfigOption()'s GUC_ACTION_SET: a metadata query can be issued while
	 * the backend is in PG parallel mode, and guc.c rejects GUC_ACTION_SET there. SAVE is exempt because a parallel
	 * worker pops it too; PG itself relies on that in execute_extension_script(). */
	/* Suppress NOTICEs: DuckLake re-runs CREATE TABLE IF NOT EXISTS, whose NOTICE would leak to the client. */
	int save_nestlevel = NewGUCNestLevel();
	::set_config_option("client_min_messages", "warning", PGC_USERSET, PGC_S_SESSION, GUC_ACTION_SAVE, true, 0, false);
	/* DuckLake-generated SQL calls DuckDB-dialect functions (month(), murmur3_32(), ...) unqualified;
	 * resolve them to the ducklake-schema UDFs deterministically, independent of the caller's search_path. */
	if (!table_read) {
		::set_config_option("search_path", "ducklake", PGC_USERSET, PGC_S_SESSION, GUC_ACTION_SAVE, true, 0, false);
	}

	SetAllowSubtransaction(true);
	BeginInternalSubTransaction(NULL);
	MemoryContextSwitchTo(old_context);

	PG_TRY();
	{
		run(arg);
		ReleaseCurrentSubTransaction();
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(old_context);
		ErrorData *edata = CopyErrorData();
		error_message = edata->message;
		FreeErrorData(edata);
		FlushErrorState();
		RollbackAndReleaseCurrentSubTransaction();
		had_error = true;
	}
	PG_END_TRY();

	SetAllowSubtransaction(false);
	MemoryContextSwitchTo(old_context);
	CurrentResourceOwner = old_owner;

	AtEOXact_GUC(false, save_nestlevel);
	return !had_error;
}

static int
SPIExecuteInSubtransaction(const duckdb::string &query, bool &had_error, duckdb::string &error_message) {
	struct Call {
		const char *query;
		int ret;
	} call = {query.c_str(), -1};
	had_error = !RunInSubtransaction(
	    [](void *arg) {
		    auto call = (Call *)arg;
		    call->ret = SPI_execute(call->query, false, 0);
	    },
	    &call, error_message, false);
	return call.ret;
}

/*
 * Every PG call that can ereport(ERROR) belongs here, not in the caller: the guard's sigsetjmp is
 * in its own frame, so a longjmp out of this function skips this frame entirely. Nothing here may
 * rely on a local destructor, and hoisting a PG call into the caller reopens the leak this split
 * exists to close.
 * Query passed by pointer: __PostgresFunctionGuard__ takes its arguments by value.
 */
static duckdb::unique_ptr<duckdb::QueryResult>
CreateSPIResultBody(const duckdb::string *query_ptr) {
	duckdb::string error_message;
	bool had_error = false;
	int ret = SPIExecuteInSubtransaction(*query_ptr, had_error, error_message);

	if (had_error) {
		duckdb::ErrorData error(duckdb::ExceptionType::IO, "SPI execution failed: " + error_message);
		return duckdb::make_uniq<duckdb::QueryResult>(std::move(error));
	}

	if (ret < 0) {
		duckdb::ErrorData error(duckdb::ExceptionType::IO,
		                        "SPI execution failed: " + duckdb::string(SPI_result_code_string(ret)));
		return duckdb::make_uniq<duckdb::QueryResult>(std::move(error));
	}

	SPITupleTable *tuptable = SPI_tuptable;
	if (!tuptable) {
		return CreateEmptyResult(ConvertSPIResultToDuckStatementType(ret));
	}

	TupleDesc tupdesc = tuptable->tupdesc;
	int num_columns = tupdesc->natts;
	uint64 num_rows = tuptable->numvals;

	duckdb::vector<duckdb::LogicalType> types;
	duckdb::vector<duckdb::Identifier> names;

	for (int i = 0; i < num_columns; i++) {
		Form_pg_attribute attr = TupleDescAttr(tupdesc, i);

		D_ASSERT(!attr->attisdropped);

		names.emplace_back(NameStr(attr->attname));

		types.push_back(pgddb::ConvertPostgresToDuckColumnType(attr));
	}

	duckdb::ClientProperties client_properties;
	auto &allocator = duckdb::Allocator::DefaultAllocator();
	auto collection_p = duckdb::make_uniq<duckdb::ColumnDataCollection>(allocator, types);

	// Reusable chunk, append state, and per-column append fn table so the loop below allocates nothing.
	duckdb::DataChunk chunk;
	chunk.Initialize(allocator, types, STANDARD_VECTOR_SIZE);
	duckdb::ColumnDataAppendState append_state;
	collection_p->InitializeAppend(append_state);

	auto values = (Datum *)palloc(num_columns * sizeof(Datum));
	auto deform_nulls = (bool *)palloc(num_columns * sizeof(bool));
	auto column_append = (pgddb::PostgresToDuckValueFn *)palloc(num_columns * sizeof(pgddb::PostgresToDuckValueFn));
	for (int i = 0; i < num_columns; i++) {
		column_append[i] = pgddb::GetPostgresToDuckValueFn(TupleDescAttr(tupdesc, i)->atttypid, chunk.data[i]);
	}

	for (idx_t row_idx = 0; row_idx < num_rows; row_idx += STANDARD_VECTOR_SIZE) {
		idx_t chunk_size = duckdb::MinValue<idx_t>(STANDARD_VECTOR_SIZE, num_rows - row_idx);
		chunk.Reset();
		for (idx_t row = 0; row < chunk_size; row++) {
			HeapTuple tuple = tuptable->vals[row_idx + row];
			heap_deform_tuple(tuple, tupdesc, values, deform_nulls);
			for (int col = 0; col < num_columns; col++) {
				auto &result = chunk.data[col];
				if (deform_nulls[col]) {
					duckdb::FlatVector::ValidityMutable(result).SetInvalid(row);
				} else {
					column_append[col](result, values[col], row);
				}
			}
		}
		chunk.SetChildCardinality(chunk_size);
		collection_p->Append(append_state, chunk);
	}

	duckdb::StatementProperties properties;
	return duckdb::make_uniq<duckdb::QueryResult>(duckdb::StatementType::SELECT_STATEMENT, properties, names,
	                                              std::move(collection_p), client_properties);
}

static duckdb::unique_ptr<duckdb::QueryResult>
CreateSPIResult(const duckdb::string &query) {
	elog(DEBUG1, "Creating SPI result for query: %s", query.c_str());

	std::lock_guard<std::recursive_mutex> lock(pgddb::GlobalProcessLock::GetLock());
	pgddb::PostgresScopedStackReset scoped_stack_reset;

	try {
		SpiConnectionScope spi;
		ActiveSnapshotScope snapshot;
		return PostgresFunctionGuard(CreateSPIResultBody, &query);
	} catch (const std::exception &ex) {
		/* Repackage rather than propagate: DuckLake's metadata manager treats an error-carrying
		 * QueryResult as a value and branches on it. */
		return duckdb::make_uniq<duckdb::QueryResult>(duckdb::ErrorData(ex));
	}
}

/* Schema of the attached catalogs' metadata tables; every attach of a database uses the same one. */
static std::mutex attached_schema_mutex;
static duckdb::string attached_schema = PGDUCKLAKE_PG_SCHEMA;

void
PgDuckLakeMetadataManager::SetAttachedSchema(const duckdb::string &schema_name) {
	std::lock_guard<std::mutex> lock(attached_schema_mutex);
	attached_schema = schema_name;
}

duckdb::string
PgDuckLakeMetadataManager::AttachedSchema() {
	std::lock_guard<std::mutex> lock(attached_schema_mutex);
	return attached_schema;
}

/* Avoids transaction.GetCatalog(): during init the AttachedDatabase is not yet reachable via db_manager. */
static void
SubstitutePgCatalogPlaceholders(duckdb::string &query) {
	auto schema = PgDuckLakeMetadataManager::AttachedSchema();
	query = duckdb::DuckLakeUtil::ReplacePlaceholders(
	    query, {{"{METADATA_CATALOG}", duckdb::SQLQuotedIdentifier::ToString(schema)},
	            {"{METADATA_CATALOG_NAME_IDENTIFIER}", "\"" PGDUCKLAKE_DUCKDB_CATALOG "\""},
	            {"{METADATA_CATALOG_NAME_LITERAL}", "'" PGDUCKLAKE_DUCKDB_CATALOG "'"},
	            {"{METADATA_SCHEMA_NAME_LITERAL}", duckdb::SQLString::ToString(schema)}});
}

/*
 * Below the guard frame -- see CreateSPIResultBody.
 * Failures become duckdb::TransactionException so DuckLake's FlushChanges() retry loop can
 * intercept unique-violations from concurrent commits; a C++ throw from here propagates through
 * the guard unchanged.
 */
static duckdb::unique_ptr<duckdb::QueryResult>
CreateSPIExecuteInSubtransactionBody(const duckdb::string *query_ptr) {
	duckdb::string error_message;
	bool had_error = false;
	int ret = SPIExecuteInSubtransaction(*query_ptr, had_error, error_message);

	if (!had_error && ret < 0) {
		error_message = duckdb::string("SPI execute failed: ") + SPI_result_code_string(ret);
		had_error = true;
	}

	if (had_error) {
		throw duckdb::TransactionException("%s", error_message.c_str());
	}

	return CreateEmptyResult(duckdb::StatementType::EXECUTE_STATEMENT);
}

static duckdb::unique_ptr<duckdb::QueryResult>
CreateSPIExecuteInSubtransaction(const duckdb::string &query) {
	elog(DEBUG1, "CreateSPIExecuteInSubtransaction: %s", query.c_str());

	std::lock_guard<std::recursive_mutex> lock(pgddb::GlobalProcessLock::GetLock());
	pgddb::PostgresScopedStackReset scoped_stack_reset;

	SpiConnectionScope spi;
	// PRE_COMMIT of a pipelined implicit txn (extended protocol) has no active snapshot; SPI needs one pushed.
	ActiveSnapshotScope snapshot;

	return PostgresFunctionGuard(CreateSPIExecuteInSubtransactionBody, &query);
}

duckdb::unique_ptr<duckdb::QueryResult>
ExecuteMetadataQueryLocally(const duckdb::string &sql) {
	return CreateSPIResult(sql);
}

namespace {

/*
 * A SELECT whose rows the worker reads batch by batch. It lives in its
 * portal's memory, so it goes with the portal however that ends.
 */
struct LocalCursor {
	uint64_t id;
	uint64_t owner;
	Portal portal;
	bool table_read;
	// Rows fetched from the portal and not sent yet, with the size each takes once detoasted.
	struct Row {
		HeapTuple tuple;
		uint64 bytes;
	} *pending;
	size_t pending_begin;
	size_t pending_end;
	size_t pending_capacity;
	uint64 pending_bytes;
	uint64 rows_seen;
	uint64 bytes_seen;
	MemoryContextCallback on_drop;
};

std::unordered_map<uint64_t, LocalCursor *> local_cursors;
uint64_t next_local_cursor = 0;

struct CursorReceiver {
	DestReceiver pub;
	LocalCursor *cursor;
};

bool
ReceiveCursorRow(TupleTableSlot *slot, DestReceiver *self) {
	LocalCursor *cursor = ((CursorReceiver *)self)->cursor;
	MemoryContext old_context = MemoryContextSwitchTo(cursor->portal->portalContext);
	if (cursor->pending_end == cursor->pending_capacity) {
		cursor->pending_capacity = Max(cursor->pending_capacity * 2, 64);
		Size size = cursor->pending_capacity * sizeof(LocalCursor::Row);
		cursor->pending = (LocalCursor::Row *)(cursor->pending ? repalloc_huge(cursor->pending, size) : palloc(size));
	}
	HeapTuple tuple = ExecCopySlotHeapTuple(slot);
	uint64 bytes = HEAPTUPLESIZE + tuple->t_len;
	if (HeapTupleHasVarWidth(tuple)) {
		slot_getallattrs(slot);
		TupleDesc tupdesc = slot->tts_tupleDescriptor;
		for (int i = 0; i < tupdesc->natts; i++) {
			if (slot->tts_isnull[i] || TupleDescAttr(tupdesc, i)->attlen != -1) {
				continue;
			}
			auto value = (struct varlena *)DatumGetPointer(slot->tts_values[i]);
			if (VARATT_IS_EXTERNAL(value) || VARATT_IS_COMPRESSED(value)) {
				bytes += toast_raw_datum_size(slot->tts_values[i]);
			}
		}
	}
	cursor->pending[cursor->pending_end++] = {tuple, bytes};
	cursor->pending_bytes += bytes;
	cursor->rows_seen++;
	cursor->bytes_seen += bytes;
	MemoryContextSwitchTo(old_context);
	return true;
}

void
StartCursorReceiver(DestReceiver *, int, TupleDesc) {
}

void
StopCursorReceiver(DestReceiver *) {
}

struct CursorOpen {
	const char *sql;
	bool table_read;
	Portal portal;
};

void
OpenCursorPortal(void *arg) {
	auto open = (CursorOpen *)arg;
	SPIParseOpenOptions options = {};
	options.cursorOptions = CURSOR_OPT_NO_SCROLL;
	// Read-only keeps the active snapshot, so a table read sees what its statement sees.
	options.read_only = open->table_read;
	open->portal = SPI_cursor_parse_open(NULL, open->sql, &options);
}

struct CursorFill {
	LocalCursor *cursor;
	uint64 budget;
};

/* Fetches until a batch is pending; the fetch size follows the row sizes seen so far. */
void
FillCursorRows(void *arg) {
	auto fill = (CursorFill *)arg;
	LocalCursor *cursor = fill->cursor;
	CursorReceiver receiver = {
	    {ReceiveCursorRow, StartCursorReceiver, StopCursorReceiver, StopCursorReceiver, DestTuplestore}, cursor};
	size_t pending = cursor->pending_end - cursor->pending_begin;
	if (pending > 0 && cursor->pending_begin > 0) {
		memmove(cursor->pending, cursor->pending + cursor->pending_begin, pending * sizeof(LocalCursor::Row));
	}
	cursor->pending_begin = 0;
	cursor->pending_end = pending;
	while (!cursor->portal->atEnd && cursor->pending_bytes < fill->budget) {
		uint64 row_bytes = cursor->rows_seen > 0 ? cursor->bytes_seen / cursor->rows_seen : 256;
		uint64 count = (fill->budget - cursor->pending_bytes) / Max(row_bytes, 1);
		PortalRunFetch(cursor->portal, FETCH_FORWARD, (long)Min(Max(count, 1), STANDARD_VECTOR_SIZE), &receiver.pub);
	}
}

/* What a LocalCursor keeps outside its portal's memory: the rows converted and not written to a page yet. */
struct CursorPages {
	duckdb::DataChunk chunk;
	pgddb::PageWriter writer;
};

std::unordered_map<uint64_t, duckdb::unique_ptr<CursorPages>> cursor_pages;

/* The materialized rows of a metadata query, kept until the worker has read them all. */
struct QueryStream {
	uint64_t owner;
	duckdb::unique_ptr<duckdb::QueryResult> result;
	duckdb::unique_ptr<duckdb::DataChunk> chunk; // the rows the next page starts in
	pgddb::PageWriter writer;
};

std::unordered_map<uint64_t, duckdb::unique_ptr<QueryStream>> query_streams;

void
ForgetCursor(void *arg) {
	uint64_t id = ((LocalCursor *)arg)->id;
	cursor_pages.erase(id);
	local_cursors.erase(id);
}

void
DropCursorPortal(Portal portal) {
	PortalDrop(portal, false);
}

struct CursorFetch {
	RowsReply *reply;
	const duckdb::string *sql;
	bool table_read;
	uint64_t owner;
};

duckdb::ErrorData
CursorError(bool table_read, const duckdb::string &message) {
	// A table read fails with the plain PostgreSQL message.
	return table_read ? duckdb::ErrorData(duckdb::ExceptionType::EXECUTOR, message)
	                  : duckdb::ErrorData(duckdb::ExceptionType::IO, "SPI execution failed: " + message);
}

/* Moves pending rows of `cursor` into `chunk`: rows up to `budget` bytes, and always one. */
void
ConvertCursorRows(LocalCursor *cursor, duckdb::DataChunk &chunk, uint64 budget) {
	TupleDesc tupdesc = cursor->portal->tupDesc;
	int num_columns = tupdesc->natts;
	chunk.Reset();
	auto values = (Datum *)palloc(num_columns * sizeof(Datum));
	auto nulls = (bool *)palloc(num_columns * sizeof(bool));
	auto column_append = (pgddb::PostgresToDuckValueFn *)palloc(num_columns * sizeof(pgddb::PostgresToDuckValueFn));
	for (int i = 0; i < num_columns; i++) {
		column_append[i] = pgddb::GetPostgresToDuckValueFn(TupleDescAttr(tupdesc, i)->atttypid, chunk.data[i]);
	}
	uint64 bytes = 0;
	size_t first = cursor->pending_begin;
	idx_t chunk_size = 0;
	for (; chunk_size < STANDARD_VECTOR_SIZE; chunk_size++) {
		if (cursor->pending_begin == cursor->pending_end ||
		    (bytes > 0 && bytes + cursor->pending[cursor->pending_begin].bytes > budget)) {
			break;
		}
		auto &row = cursor->pending[cursor->pending_begin++];
		bytes += row.bytes;
		cursor->pending_bytes -= row.bytes;
		heap_deform_tuple(row.tuple, tupdesc, values, nulls);
		for (int col = 0; col < num_columns; col++) {
			auto &result = chunk.data[col];
			if (nulls[col]) {
				duckdb::FlatVector::ValidityMutable(result).SetInvalid(chunk_size);
			} else {
				column_append[col](result, values[col], chunk_size);
			}
		}
	}
	chunk.SetChildCardinality(chunk_size);
	for (size_t i = first; i < cursor->pending_begin; i++) {
		heap_freetuple(cursor->pending[i].tuple);
	}
	pfree(values);
	pfree(nulls);
	pfree(column_append);
}

/* Below the guard frame -- see CreateSPIResultBody. */
bool
FetchCursorBody(CursorFetch *fetch) {
	RowsReply &reply = *fetch->reply;
	duckdb::string error_message;
	LocalCursor *cursor;
	if (reply.cursor == 0) {
		CursorOpen open = {fetch->sql->c_str(), fetch->table_read, nullptr};
		if (!RunInSubtransaction(OpenCursorPortal, &open, error_message, fetch->table_read)) {
			reply.error = CursorError(fetch->table_read, error_message);
			return false;
		}
		cursor = (LocalCursor *)MemoryContextAllocZero(open.portal->portalContext, sizeof(LocalCursor));
		cursor->id = ++next_local_cursor;
		cursor->owner = fetch->owner;
		cursor->portal = open.portal;
		cursor->table_read = fetch->table_read;
		cursor->on_drop.func = ForgetCursor;
		cursor->on_drop.arg = cursor;
		local_cursors[cursor->id] = cursor;
		MemoryContextRegisterResetCallback(open.portal->portalContext, &cursor->on_drop);
		reply.cursor = cursor->id;

		TupleDesc tupdesc = cursor->portal->tupDesc;
		for (int i = 0; i < tupdesc->natts; i++) {
			Form_pg_attribute attr = TupleDescAttr(tupdesc, i);
			reply.names.emplace_back(NameStr(attr->attname));
			reply.types.push_back(pgddb::ConvertPostgresToDuckColumnType(attr));
		}
		auto pages = duckdb::make_uniq<CursorPages>();
		pages->chunk.Initialize(duckdb::Allocator::DefaultAllocator(), reply.types, STANDARD_VECTOR_SIZE);
		cursor_pages[cursor->id] = std::move(pages);
	} else {
		auto entry = local_cursors.find(reply.cursor);
		if (entry == local_cursors.end() || entry->second->owner != fetch->owner) {
			reply.cursor = 0;
			reply.error = duckdb::ErrorData(
			    duckdb::ExceptionType::EXECUTOR,
			    "the cursor of a scan that the shared DuckDB worker reads was closed with its (sub)transaction");
			return false;
		}
		cursor = entry->second;
	}

	auto &pages = *cursor_pages[cursor->id];
	while (reply.pages_used < reply.pages->size()) {
		if (pages.writer.Done()) {
			// A batch is what one page can take.
			CursorFill fill = {cursor, reply.page_size};
			if (!RunInSubtransaction(FillCursorRows, &fill, error_message, cursor->table_read)) {
				reply.error = CursorError(cursor->table_read, error_message);
				PortalDrop(cursor->portal, false);
				reply.cursor = 0;
				return false;
			}
			if (cursor->pending_begin == cursor->pending_end) {
				PortalDrop(cursor->portal, false);
				reply.cursor = 0;
				return true;
			}
			ConvertCursorRows(cursor, pages.chunk, reply.page_size);
			pages.writer.Begin(pages.chunk, true);
		}

		pages.writer.WriteNext((*reply.pages)[reply.pages_used], reply.page_size);
		reply.pages_used++;
		if (pages.writer.Done() && cursor->portal->atEnd && cursor->pending_begin == cursor->pending_end) {
			PortalDrop(cursor->portal, false);
			reply.cursor = 0;
			return true;
		}
		// The cancel is raised once the pages written so far are on their way.
		if (pgddb::pg::QueryInterruptPending(true)) {
			break;
		}
	}
	return true;
}

void
FetchCursor(RowsReply &reply, const duckdb::string &sql, bool table_read, uint64_t owner) {
	std::lock_guard<std::recursive_mutex> lock(pgddb::GlobalProcessLock::GetLock());
	pgddb::PostgresScopedStackReset scoped_stack_reset;

	bool opens = reply.cursor == 0;
	CursorFetch fetch = {&reply, &sql, table_read, owner};
	try {
		SpiConnectionScope spi;
		std::optional<ActiveSnapshotScope> snapshot;
		if ((opens && !table_read) || !ActiveSnapshotSet()) {
			snapshot.emplace();
		}
		PostgresFunctionGuard(FetchCursorBody, &fetch);
	} catch (const std::exception &ex) {
		reply.error = duckdb::ErrorData(ex);
		auto entry = local_cursors.find(reply.cursor);
		if (entry != local_cursors.end()) {
			try {
				PostgresFunctionGuard(DropCursorPortal, entry->second->portal);
			} catch (const std::exception &) {
			}
		}
		reply.cursor = 0;
	}
}

/* Writes the stream's next pages; the stream is kept under `id` while rows are left. */
void
WriteQueryStream(RowsReply &reply, uint64_t id, duckdb::unique_ptr<QueryStream> stream) {
	reply.cursor = 0;
	while (reply.pages_used < reply.pages->size()) {
		if (stream->writer.Done()) {
			if (!stream->chunk || stream->chunk->size() == 0) {
				return;
			}
			stream->writer.Begin(*stream->chunk, true);
		}
		stream->writer.WriteNext((*reply.pages)[reply.pages_used], reply.page_size);
		reply.pages_used++;
		if (stream->writer.Done()) {
			stream->chunk = stream->result->Fetch();
		}
	}
	if (stream->writer.Done() && (!stream->chunk || stream->chunk->size() == 0)) {
		return;
	}
	reply.cursor = id;
	query_streams[id] = std::move(stream);
}

} // namespace

void
OpenCursorLocally(RowsReply &reply, const duckdb::string &sql, bool table_read, uint64_t owner) {
	elog(DEBUG1, "Opening worker cursor: %s", sql.c_str());
	reply.cursor = 0;
	FetchCursor(reply, sql, table_read, owner);
}

void
OpenQueryLocally(RowsReply &reply, const duckdb::string &sql, uint64_t owner) {
	auto stream = duckdb::make_uniq<QueryStream>();
	stream->owner = owner;
	stream->result = CreateSPIResult(sql);
	if (stream->result->HasError()) {
		reply.error = stream->result->GetErrorObject();
		return;
	}
	reply.statement_type = stream->result->GetStatementType();
	reply.types = stream->result->GetTypes();
	for (auto &name : stream->result->GetNames()) {
		reply.names.push_back(name.GetIdentifierName());
	}
	stream->chunk = stream->result->Fetch();
	WriteQueryStream(reply, ++next_local_cursor, std::move(stream));
}

void
FetchRowsLocally(RowsReply &reply, uint64_t owner) {
	auto entry = query_streams.find(reply.cursor);
	if (entry != query_streams.end() && entry->second->owner == owner) {
		auto stream = std::move(entry->second);
		query_streams.erase(entry);
		WriteQueryStream(reply, reply.cursor, std::move(stream));
		return;
	}
	duckdb::string no_sql;
	FetchCursor(reply, no_sql, false, owner);
}

void
ForgetQueryRowsLocally(uint64_t owner) {
	for (auto entry = query_streams.begin(); entry != query_streams.end();) {
		entry = entry->second->owner == owner ? query_streams.erase(entry) : std::next(entry);
	}
}

bool
HasCursorsLocally(uint64_t owner) {
	for (auto &entry : local_cursors) {
		if (entry.second->owner == owner) {
			return true;
		}
	}
	return false;
}

void
CloseCursorsLocally(uint64_t owner) {
	std::lock_guard<std::recursive_mutex> lock(pgddb::GlobalProcessLock::GetLock());
	duckdb::vector<Portal> portals;
	for (auto &entry : local_cursors) {
		if (entry.second->owner == owner) {
			portals.push_back(entry.second->portal);
		}
	}
	for (auto portal : portals) {
		PostgresFunctionGuard(DropCursorPortal, portal);
	}
}
duckdb::unique_ptr<duckdb::QueryResult>
ExecuteMetadataCommitLocally(const duckdb::string &sql) {
	/* Skip the snapshot sync trigger: nothing to reverse-sync, and it crashes on a DuckDB worker thread
	 * (PG's InterruptHoldoffCount is not thread-safe). */
	SkipSnapshotSyncGuard sync_guard;
	return CreateSPIExecuteInSubtransaction(sql);
}

/* SPI is reachable only from the worker's main thread while it primes the engine or refreshes secrets. */
static void
RequireWorkerSpiAccess() {
	if (!(pgddb::OnWorkerMainThread() && IsTransactionState())) {
		pgddb::pg::ThrowProtocolError("DuckLake metadata query issued outside a worker session");
	}
}

static std::string
WorkerRequest(char kind, const duckdb::string &sql) {
	std::string request(1, kind);
	request += sql;
	return request;
}

duckdb::shared_ptr<duckdb::ClientContext>
PgDuckLakeMetadataManager::WorkerSessionContext() {
	auto context = transaction.context.lock();
	return context ? pgducklake::WorkerSessionContext(*context) : nullptr;
}

/* In a worker session the dispatching backend runs the SQL, inside its own transaction and snapshot. */
duckdb::unique_ptr<duckdb::QueryResult>
PgDuckLakeMetadataManager::RunMetadataQuery(const duckdb::string &query) {
	if (auto context = WorkerSessionContext()) {
		return BackendQueryResult(*context, query);
	}
	RequireWorkerSpiAccess();
	return CreateSPIResult(query);
}

PgDuckLakeMetadataManager::PgDuckLakeMetadataManager(duckdb::DuckLakeTransaction &transaction_, bool v1_1)
    : duckdb::PostgresNativeMetadataManager(transaction_) {
	if (v1_1) {
		v1_1_statements =
		    duckdb::make_uniq<duckdb::DuckLakeMetadataManagerV1_1<duckdb::PostgresMetadataManager>>(transaction_);
	}
}

duckdb::unique_ptr<duckdb::DuckLakeMetadataManager>
PgDuckLakeMetadataManager::CreateForVersion(duckdb::DuckLakeVersion version) {
	if (version != duckdb::DuckLakeVersion::V1_1) {
		throw duckdb::NotImplementedException("pg_ducklake does not support DuckLake catalog version %s",
		                                      duckdb::DuckLakeVersionToString(version));
	}
	return duckdb::make_uniq<PgDuckLakeMetadataManager>(transaction, true);
}

#define PGDUCKLAKE_VERSIONED_STATEMENT(method)                                                                         \
	duckdb::string PgDuckLakeMetadataManager::method() {                                                               \
		return v1_1_statements ? v1_1_statements->method() : duckdb::PostgresNativeMetadataManager::method();          \
	}

PGDUCKLAKE_VERSIONED_STATEMENT(GetSchemaTableStatement)
PGDUCKLAKE_VERSIONED_STATEMENT(GetDataFileTableStatement)
PGDUCKLAKE_VERSIONED_STATEMENT(GetDeleteFileTableStatement)
PGDUCKLAKE_VERSIONED_STATEMENT(GetFileColumnStatsTableStatement)
PGDUCKLAKE_VERSIONED_STATEMENT(GetTableColumnStatsTableStatement)
PGDUCKLAKE_VERSIONED_STATEMENT(GetCreateTableStatements)
PGDUCKLAKE_VERSIONED_STATEMENT(GetVersionString)

#undef PGDUCKLAKE_VERSIONED_STATEMENT

PgDuckLakeMetadataManager::~PgDuckLakeMetadataManager() {
}

/* find()-guarded: GetCatalog() is unsafe during init, and these placeholders never appear in init queries. */
static void
SubstitutePathPlaceholders(duckdb::string &query, duckdb::DuckLakeTransaction &transaction) {
	if (query.find("{DATA_PATH}") == duckdb::string::npos && query.find("{METADATA_PATH}") == duckdb::string::npos) {
		return;
	}
	auto &catalog = transaction.GetCatalog();
	query = duckdb::DuckLakeUtil::ReplacePlaceholders(
	    query, {{"{DATA_PATH}", duckdb::SQLString::ToString(catalog.DataPath())},
	            {"{METADATA_PATH}", duckdb::SQLString::ToString(catalog.MetadataPath())}});
}

duckdb::unique_ptr<duckdb::QueryResult>
PgDuckLakeMetadataManager::Query(duckdb::string &query) {
	SubstitutePathPlaceholders(query, transaction);
	SubstitutePgCatalogPlaceholders(query);
	return RunMetadataQuery(query);
}

/* A worker session cannot scan the inlined heap table, and its backend cannot run this DuckDB-dialect
 * query, so the query runs here over the table's rows, which the backend ships batch by batch. */
duckdb::unique_ptr<duckdb::QueryResult>
PgDuckLakeMetadataManager::QueryInlinedDataInWorker(duckdb::ClientContext &session, duckdb::DuckLakeSnapshot snapshot,
                                                    duckdb::string query) {
	const duckdb::string catalog_prefix = "{METADATA_CATALOG}.";
	auto start = query.find(catalog_prefix);
	if (start == duckdb::string::npos) {
		throw duckdb::InternalException("inlined-data query names no metadata table: %s", query);
	}
	auto end = start + catalog_prefix.size();
	if (query[end] == '"') {
		// A quote inside a quoted identifier is doubled.
		for (end++; end < query.size(); end++) {
			if (query[end] == '"' && query[++end] != '"') {
				break;
			}
		}
	} else {
		while (end < query.size() && (isalnum((unsigned char)query[end]) || query[end] == '_')) {
			end++;
		}
	}
	auto table_ref = query.substr(start, end - start);

	auto fetch = "SELECT * FROM " + table_ref;
	SubstitutePgCatalogPlaceholders(fetch);
	duckdb::unique_ptr<BackendRows> backend_rows;
	try {
		backend_rows = duckdb::make_uniq<BackendRows>(session, fetch);
	} catch (const std::exception &ex) {
		duckdb::ErrorData error(ex);
		if (error.Type() == duckdb::ExceptionType::INTERRUPT) {
			throw;
		}
		return duckdb::make_uniq<duckdb::QueryResult>(std::move(error));
	}
	query = duckdb::StringUtil::Replace(query, table_ref, backend_rows->TableExpression());
	SubstituteTransactionPlaceholders(snapshot, query);
	return transaction.ExecuteRaw(query);
}

duckdb::unique_ptr<duckdb::QueryResult>
PgDuckLakeMetadataManager::QueryInlinedData(duckdb::DuckLakeSnapshot snapshot, duckdb::string query) {
	auto context = WorkerSessionContext();
	if (!context) {
		pgddb::pg::ThrowProtocolError("DuckLake inlined data read outside a worker session");
	}
	return QueryInlinedDataInWorker(*context, snapshot, query);
}

duckdb::unique_ptr<duckdb::QueryResult>
PgDuckLakeMetadataManager::Query(duckdb::DuckLakeSnapshot snapshot, duckdb::string &query) {
	// Commit info goes in last so that placeholder-like text inside it is kept verbatim.
	SubstitutePathPlaceholders(query, transaction);
	SubstitutePgCatalogPlaceholders(query);
	SubstituteTransactionPlaceholders(snapshot, query);
	return RunMetadataQuery(query);
}

duckdb::unique_ptr<duckdb::QueryResult>
PgDuckLakeMetadataManager::Execute(duckdb::string &query) {
	return Query(query);
}

duckdb::unique_ptr<duckdb::QueryResult>
PgDuckLakeMetadataManager::Execute(duckdb::DuckLakeSnapshot snapshot, duckdb::string &query) {
	return Query(snapshot, query);
}

duckdb::unique_ptr<duckdb::QueryResult>
PgDuckLakeMetadataManager::ExecuteCommit(duckdb::DuckLakeSnapshot snapshot, duckdb::string &query) {
	SubstitutePathPlaceholders(query, transaction);
	SubstitutePgCatalogPlaceholders(query);
	SubstituteTransactionPlaceholders(snapshot, query);
	// SPI takes a C string, which would silently truncate the batch at the NUL.
	if (query.find('\0') != duckdb::string::npos) {
		throw duckdb::InvalidInputException(
		    "A DuckLake catalog on PostgreSQL cannot store text that contains a NUL byte, "
		    "such as a partition value, a name or a commit message");
	}
	if (auto context = WorkerSessionContext()) {
		// Empty, or a QUERY_ERROR frame.
		auto reply = pgddb::WorkerSessionRequest(*context, WorkerRequest(WORKER_REQUEST_COMMIT, query));
		if (!reply.empty()) {
			// The type DuckLake's commit retry loop looks for.
			throw duckdb::TransactionException(
			    "%s", pgddb::DecodeErrorFrame(reply.data(), reply.size()).RawMessage().c_str());
		}
		return CreateEmptyResult(duckdb::StatementType::EXECUTE_STATEMENT);
	}
	RequireWorkerSpiAccess();
	return ExecuteMetadataCommitLocally(query);
}

/* The SPI subtransaction already makes the batch atomic; BEGIN/COMMIT cannot run over SPI. */
duckdb::unique_ptr<duckdb::QueryResult>
PgDuckLakeMetadataManager::ExecuteInTransaction(duckdb::string &query) {
	return Query(query);
}

bool
PgDuckLakeMetadataManager::IsInitialized() {

	auto tup = SearchSysCache1(NAMESPACENAME, CStringGetDatum(MetadataSchemaName()));

	if (!HeapTupleIsValid(tup))
		return false;

	auto nspoid = ((Form_pg_namespace)GETSTRUCT(tup))->oid;
	ReleaseSysCache(tup);

	auto rel = table_open(RelationRelationId, AccessShareLock);

	ScanKeyData scankey;

	ScanKeyInit(&scankey, Anum_pg_class_relnamespace, BTEqualStrategyNumber, F_OIDEQ, ObjectIdGetDatum(nspoid));

	auto scan = systable_beginscan(rel, ClassNameNspIndexId, /* pg_class_relname_nsp_index */
	                               true, NULL, 1, &scankey);

	bool found = false;

	while (HeapTupleIsValid(tup = systable_getnext(scan))) {
		Form_pg_class classForm = (Form_pg_class)GETSTRUCT(tup);
		const char *relname = NameStr(classForm->relname);

		if (strncmp(relname, "ducklake_", 9) == 0 && classForm->relkind == RELKIND_RELATION) {
			found = true;
			break;
		}
	}

	systable_endscan(scan);
	table_close(rel, AccessShareLock);

	return found;
}

/* Below the guard frame -- see CreateSPIResultBody. */
static void
EnsureSnapshotTriggerBody() {
	auto save_nestlevel = NewGUCNestLevel();
	::SetConfigOption("duckdb.force_execution", "false", PGC_USERSET, PGC_S_SESSION);

	duckdb::string error_message;
	bool had_error = false;
	int ret = SPIExecuteInSubtransaction(duckdb::StringUtil::Format(R"(
		SELECT 1 FROM pg_trigger t
		JOIN pg_class c ON t.tgrelid = c.oid
		JOIN pg_namespace n ON c.relnamespace = n.oid
		WHERE n.nspname = %s
		  AND c.relname = 'ducklake_snapshot'
		  AND t.tgname = 'ducklake_snapshot_sync_trigger'
		)",
	                                                                duckdb::SQLString(MetadataSchemaName())),
	                                     had_error, error_message);

	if (!had_error && ret == SPI_OK_SELECT && SPI_processed == 0) {
		// OR REPLACE: two backends can race the probe; the loser must not error on the duplicate trigger.
		ret = SPIExecuteInSubtransaction(
		    duckdb::StringUtil::Format(R"(
		CREATE OR REPLACE TRIGGER ducklake_snapshot_sync_trigger
		AFTER INSERT ON %s.ducklake_snapshot
		FOR EACH ROW
		EXECUTE FUNCTION ducklake._snapshot_trigger()
		)",
		                               duckdb::SQLQuotedIdentifier::ToString(MetadataSchemaName())),
		    had_error, error_message);
	}

	AtEOXact_GUC(false, save_nestlevel);

	if (had_error || ret < 0) {
		if (!had_error) {
			error_message = SPI_result_code_string(ret);
		}
		throw duckdb::IOException("EnsureSnapshotTrigger failed: %s", error_message.c_str());
	}
}

/* Raw SPI: runs inside DuckDB's ATTACH path, where re-entering DuckDB would recurse infinitely. */
void
PgDuckLakeMetadataManager::EnsureSnapshotTrigger() {
	std::lock_guard<std::recursive_mutex> lock(pgddb::GlobalProcessLock::GetLock());
	pgddb::PostgresScopedStackReset scoped_stack_reset;

	SpiConnectionScope spi;
	ActiveSnapshotScope snapshot;

	/* No repackaging: this function already reports failure by throwing, so the guard's exception
	 * can propagate as-is. */
	PostgresFunctionGuard(EnsureSnapshotTriggerBody);
}

bool
PgDuckLakeMetadataManager::MetadataExists() {
	// A worker session attaches a backend's catalog, which only that backend may see yet.
	if (auto context = WorkerSessionContext()) {
		auto result = BackendQueryResult(*context, duckdb::StringUtil::Format(R"(
		SELECT 1 FROM pg_catalog.pg_class c
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = %s AND c.relkind = 'r' AND starts_with(c.relname, 'ducklake_')
		LIMIT 1
		)",
		                                                                      duckdb::SQLString(AttachedSchema())));
		if (result->HasError()) {
			result->ThrowError();
		}
		if (!result->Fetch()) {
			return false;
		}
		// A catalog that another client created has no trigger yet.
		result = BackendQueryResult(*context, duckdb::StringUtil::Format(R"(
		DO $do$
		BEGIN
			IF NOT EXISTS (SELECT FROM pg_catalog.pg_trigger
			               WHERE tgrelid = '%s.ducklake_snapshot'::pg_catalog.regclass
			                 AND tgname = 'ducklake_snapshot_sync_trigger') THEN
				CREATE TRIGGER ducklake_snapshot_sync_trigger
				AFTER INSERT ON %s.ducklake_snapshot
				FOR EACH ROW
				EXECUTE FUNCTION ducklake._snapshot_trigger();
			END IF;
		END
		$do$
		)",
		                                                                 duckdb::StringUtil::Replace(
		                                                                     duckdb::SQLQuotedIdentifier::ToString(AttachedSchema()), "'", "''"),
		                                                                 duckdb::SQLQuotedIdentifier::ToString(AttachedSchema())));
		if (result->HasError()) {
			throw duckdb::IOException("EnsureSnapshotTrigger failed: %s", result->GetError());
		}
		return true;
	}
	// Base MetadataExists probes ducklake_metadata, aborting the PG txn when absent; scan pg_class instead.
	bool initialized = IsInitialized();
	if (initialized)
		EnsureSnapshotTrigger();
	return initialized;
}

duckdb::unique_ptr<duckdb::QueryResult>
PgDuckLakeMetadataManager::AttachMetadata(const duckdb::string & /*attach_query*/) {
	// Metadata lives in PG via SPI, nothing to ATTACH; return empty success so Initialize() reaches MetadataExists().
	return CreateEmptyResult(duckdb::StatementType::SELECT_STATEMENT);
}

void
PgDuckLakeMetadataManager::InitializeDuckLake(bool has_explicit_schema, duckdb::DuckLakeEncryption encryption) {
	DuckLakeMetadataManager::InitializeDuckLake(has_explicit_schema, encryption);
	if (auto context = WorkerSessionContext()) {
		auto result = BackendQueryResult(
		    *context, duckdb::StringUtil::Format(R"(
		CREATE OR REPLACE TRIGGER ducklake_snapshot_sync_trigger
		AFTER INSERT ON %s.ducklake_snapshot
		FOR EACH ROW
		EXECUTE FUNCTION ducklake._snapshot_trigger()
		)",
		                                         duckdb::SQLQuotedIdentifier::ToString(AttachedSchema())));
		if (result->HasError()) {
			throw duckdb::IOException("EnsureSnapshotTrigger failed: %s", result->GetError());
		}
		return;
	}
	EnsureSnapshotTrigger();
}

duckdb::Identifier
PgDuckLakeMetadataManager::GetInlinedTableQueries(duckdb::DuckLakeSnapshot commit_snapshot,
                                                  const duckdb::DuckLakeTableInfo &table,
                                                  duckdb::vector<duckdb::string> &inlined_tables,
                                                  duckdb::string &inlined_table_queries) {
	auto table_name =
	    DuckLakeMetadataManager::GetInlinedTableQueries(commit_snapshot, table, inlined_tables, inlined_table_queries);

	// Grant predefined roles so SPI metadata queries succeed regardless of who created the inlined data table.
	duckdb::string roles;
	for (const char *role : {superuser_role, writer_role, reader_role}) {
		if (role && role[0] != '\0') {
			if (!roles.empty())
				roles += ", ";
			roles += duckdb::StringUtil::Format("%s", duckdb::SQLIdentifier(role));
		}
	}
	if (!roles.empty()) {
		inlined_table_queries += duckdb::StringUtil::Format("\nGRANT ALL ON {METADATA_CATALOG}.%s TO %s;",
		                                                    duckdb::SQLIdentifier(table_name), roles);
	}

	return table_name;
}

TableInliningState
GetTableInliningState(Oid table_oid, uint64_t *table_id_out, uint64_t *schema_version_out, int64_t *row_limit_out) {
	int ret;
	TableInliningState state = TI_NO_TABLE;

	if ((ret = SPI_connect()) < 0) {
		elog(ERROR, "SPI_connect failed: %d", ret);
		return TI_NO_TABLE;
	}

	HeapTuple tp = SearchSysCache1(RELOID, ObjectIdGetDatum(table_oid));
	if (!HeapTupleIsValid(tp)) {
		SPI_finish();
		return TI_NO_TABLE;
	}

	Form_pg_class reltup = (Form_pg_class)GETSTRUCT(tp);
	char *table_name = pstrdup(NameStr(reltup->relname));
	Oid schema_oid = reltup->relnamespace;
	ReleaseSysCache(tp);

	HeapTuple ntp = SearchSysCache1(NAMESPACEOID, ObjectIdGetDatum(schema_oid));
	if (!HeapTupleIsValid(ntp)) {
		SPI_finish();
		return TI_NO_TABLE;
	}

	Form_pg_namespace nstup = (Form_pg_namespace)GETSTRUCT(ntp);
	char *schema_name = pstrdup(NameStr(nstup->nspname));
	ReleaseSysCache(ntp);

	/* Schema-bumping DDL keeps the old inlined-data row, so read the MAX(schema_version) one. */
	// Names go as query parameters, not interpolated: they are data values here and may contain quotes.
	const char *metadata = MetadataSchemaIdentifier();
	const char *query = psprintf(R"(
		SELECT dt.table_id,
		       (SELECT MAX(idt.schema_version)
		        FROM %s.ducklake_inlined_data_tables idt
		        WHERE idt.table_id = dt.table_id),
		       (SELECT m.value::bigint
		        FROM %s.ducklake_metadata m
		        WHERE m.key = 'data_inlining_row_limit'
		        AND m.scope IS NULL)
		FROM %s.ducklake_table dt
		JOIN %s.ducklake_schema ds ON dt.schema_id = ds.schema_id
		WHERE dt.table_name = $1
		  AND ds.schema_name = $2
		  AND dt.end_snapshot IS NULL
		  AND ds.end_snapshot IS NULL
		LIMIT 1)",
	                             metadata, metadata, metadata, metadata);
	Oid arg_types[2] = {TEXTOID, TEXTOID};
	Datum arg_values[2] = {CStringGetTextDatum(table_name), CStringGetTextDatum(schema_name)};

	ret = SPI_execute_with_args(query, 2, arg_types, arg_values, NULL, true, 1);
	if (ret == SPI_OK_SELECT && SPI_processed > 0) {
		HeapTuple tuple = SPI_tuptable->vals[0];
		bool isnull;

		/* col 0: table_id (must be present; NULL here means no ducklake row) */
		Datum table_id_datum = SPI_getbinval(tuple, SPI_tuptable->tupdesc, 1, &isnull);
		if (isnull) {
			state = TI_NO_TABLE;
			goto done;
		}
		uint64_t table_id = DatumGetInt64(table_id_datum);

		/* col 1: MAX inlined schema_version (NULL if no inlined_data_tables row) */
		Datum sv_datum = SPI_getbinval(tuple, SPI_tuptable->tupdesc, 2, &isnull);
		if (isnull) {
			state = TI_NO_INLINED_TABLE;
			goto done;
		}
		uint64_t schema_version = DatumGetInt64(sv_datum);

		/* col 2: data_inlining_row_limit must be explicitly set > 0 */
		Datum limit_datum = SPI_getbinval(tuple, SPI_tuptable->tupdesc, 3, &isnull);
		if (isnull || DatumGetInt64(limit_datum) <= 0) {
			state = TI_NO_INLINED_TABLE;
			goto done;
		}
		int64_t row_limit = DatumGetInt64(limit_datum);

		*table_id_out = table_id;
		*schema_version_out = schema_version;
		if (row_limit_out)
			*row_limit_out = row_limit;
		state = TI_OK;
	}

done:

	SPI_finish();
	return state;
}

bool
GetTableInliningInfo(Oid table_oid, uint64_t *table_id_out, uint64_t *schema_version_out) {
	return GetTableInliningState(table_oid, table_id_out, schema_version_out, NULL) == TI_OK;
}

} // namespace pgducklake
