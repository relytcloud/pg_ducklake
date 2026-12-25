/*
 * Shared per-database DuckDB worker: read-only SELECTs that reference no
 * PostgreSQL relation are planned and run there, so their backend needs no
 * DuckDB instance; the DuckLake metadata SQL they need comes back as RPCs that
 * the dispatching backend answers over SPI.
 *
 * The worker attaches the DuckLake once per backend, under a name only that
 * backend's queries use. DuckLake keys its caches by attach, so backends share
 * the engine but never a cached snapshot: what one backend sees inside its
 * transaction cannot reach another, and a backend that aborts such a
 * transaction gets a fresh attach.
 */

#include "pgducklake/constants.hpp"
#include "pgducklake/direct_insert/direct_insert.hpp"
#include "pgducklake/duckdb_manager.hpp"
#include "pgducklake/duckdb_worker.hpp"
#include "pgducklake/functions.hpp"
#include "pgducklake/guc.hpp"
#include "pgducklake/pgducklake_metadata_manager.hpp"

#include <exception>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>

#include "pgddb/pg/guc.hpp"
#include "pgddb/pgddb_planner.hpp"
#include "pgddb/worker/worker_protocol.hpp"

#include <duckdb/common/error_data.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp>
#include <duckdb/common/exception.hpp>
#include <duckdb/common/string_util.hpp>
#include <duckdb/common/types/column/column_data_collection.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/parser/parsed_data/create_table_function_info.hpp>
#include <duckdb/main/query_result.hpp>
#include <duckdb/transaction/transaction_context.hpp>

extern "C" {
#include "postgres.h"

#include "access/xact.h"
#include "access/xlog.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "nodes/parsenodes.h"
#include "commands/extension.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/procarray.h"
#include "tcop/tcopprot.h"
#include "utils/elog.h"
#include "utils/inval.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/tuplestore.h"
}

#include "pgddb/utility/cpp_wrapper.hpp"

namespace pgducklake {

namespace {

struct RegisteredRows {
	duckdb::shared_ptr<duckdb::ColumnDataCollection> rows;
	duckdb::vector<duckdb::Identifier> names;
};

std::mutex g_backend_rows_mutex;
std::unordered_map<uint64_t, RegisteredRows> g_backend_rows;
uint64_t g_next_backend_rows_token = 0;

struct BackendRowsBindData : public duckdb::TableFunctionData {
	duckdb::shared_ptr<duckdb::ColumnDataCollection> rows;
};

struct BackendRowsScanState : public duckdb::GlobalTableFunctionState {
	duckdb::ColumnDataScanState scan;
};

duckdb::unique_ptr<duckdb::FunctionData>
BackendRowsBind(duckdb::ClientContext &, duckdb::TableFunctionBindInput &input,
                duckdb::vector<duckdb::LogicalType> &return_types, duckdb::vector<duckdb::Identifier> &names) {
	auto token = input.inputs[0].GetValue<uint64_t>();
	std::lock_guard<std::mutex> lock(g_backend_rows_mutex);
	auto entry = g_backend_rows.find(token);
	if (entry == g_backend_rows.end()) {
		throw duckdb::InvalidInputException("pgducklake_backend_rows: unknown token");
	}
	auto bind_data = duckdb::make_uniq<BackendRowsBindData>();
	bind_data->rows = entry->second.rows;
	return_types = bind_data->rows->Types();
	names = entry->second.names;
	return std::move(bind_data);
}

duckdb::unique_ptr<duckdb::GlobalTableFunctionState>
BackendRowsInit(duckdb::ClientContext &, duckdb::TableFunctionInitInput &input) {
	auto state = duckdb::make_uniq<BackendRowsScanState>();
	input.bind_data->Cast<BackendRowsBindData>().rows->InitializeScan(state->scan);
	return std::move(state);
}

void
BackendRowsScan(duckdb::ClientContext &, duckdb::TableFunctionInput &input, duckdb::DataChunk &output) {
	auto &rows = *input.bind_data->Cast<BackendRowsBindData>().rows;
	rows.Scan(input.global_state->Cast<BackendRowsScanState>().scan, output);
}

void
RegisterBackendRowsFunction(duckdb::DatabaseInstance &db) {
	duckdb::TableFunction function("pgducklake_backend_rows", {duckdb::LogicalType::UBIGINT}, BackendRowsScan,
	                               BackendRowsBind, BackendRowsInit);
	duckdb::CreateTableFunctionInfo info(function);
	duckdb::Catalog::GetSystemCatalog(db).CreateTableFunction(duckdb::CatalogTransaction::GetSystemTransaction(db),
	                                                          info);
}

bool
IsIdentifierChar(char c) {
	return isalnum((unsigned char)c) || c == '_';
}

/* `sql` with the DuckLake named as `catalog` instead of PGDUCKLAKE_DUCKDB_CATALOG. */
std::string
RenameCatalog(const std::string &sql, const std::string &catalog) {
	const std::string name = PGDUCKLAKE_DUCKDB_CATALOG;
	std::string text;
	for (size_t i = 0; i < sql.size();) {
		bool match = sql.compare(i, name.size(), name) == 0 && (i == 0 || !IsIdentifierChar(sql[i - 1])) &&
		             (i + name.size() == sql.size() || !IsIdentifierChar(sql[i + name.size()]));
		text += match ? catalog : std::string(1, sql[i]);
		i += match ? name.size() : 1;
	}
	return text;
}

duckdb::table_function_bind_replace_t builtin_query_bind_replace;

duckdb::unique_ptr<duckdb::TableRef>
SessionQueryBindReplace(duckdb::ClientContext &context, duckdb::TableFunctionBindInput &input) {
	if (!input.inputs[0].IsNull()) {
		input.inputs[0] = duckdb::Value(RenameCatalog(input.inputs[0].ToString(), SessionCatalogName(context)));
	}
	return builtin_query_bind_replace(context, input);
}

/* The text given to query() names the DuckLake like a backend does. */
void
OverrideQueryFunction(duckdb::DatabaseInstance &db) {
	auto &catalog = duckdb::Catalog::GetSystemCatalog(db);
	auto transaction = duckdb::CatalogTransaction::GetSystemTransaction(db);
	auto entry = catalog.GetSchema(transaction, duckdb::Identifier(DEFAULT_SCHEMA))
	                 .GetEntry(transaction, duckdb::CatalogType::TABLE_FUNCTION_ENTRY, duckdb::Identifier("query"));
	duckdb::TableFunction function = *entry->Cast<duckdb::TableFunctionCatalogEntry>().functions.functions[0];
	builtin_query_bind_replace = function.bind_replace;
	function.bind_replace = SessionQueryBindReplace;
	duckdb::CreateTableFunctionInfo info(function);
	info.internal = true;
	info.on_conflict = duckdb::OnCreateConflict::REPLACE_ON_CONFLICT;
	catalog.CreateTableFunction(transaction, info);
}

} // namespace

namespace {

/* Worker: the attach serving one backend. */
struct BackendCatalog {
	int pid;
	std::string generation;
};

std::mutex g_backend_catalogs_mutex;
std::unordered_map<std::string, BackendCatalog> g_backend_catalogs;

/* A backend tag is "<catalog>:<pid>:<generation>"; the backend changes the generation to ask for a fresh attach. */
struct BackendTag {
	std::string catalog;
	int pid;
	std::string generation;
};

BackendTag
ParseBackendTag(const std::string &tag) {
	auto parts = duckdb::StringUtil::Split(tag, ':');
	if (parts.size() != 3) {
		throw duckdb::IOException("malformed duckdb worker backend tag");
	}
	return {parts[0], std::stoi(parts[1]), parts[2]};
}

void
RunOrThrow(duckdb::Connection &con, const std::string &sql) {
	auto result = con.Query(sql);
	if (result->HasError()) {
		result->ThrowError();
	}
}

/*
 * Session thread. The attach reads DuckLake metadata through the session's
 * backend, so the mutex is not held across it; a backend starts one query at
 * a time, so nothing else touches its entry meanwhile.
 */
void
EnsureBackendCatalog(duckdb::Connection &con, const BackendTag &tag) {
	{
		std::lock_guard<std::mutex> lock(g_backend_catalogs_mutex);
		auto entry = g_backend_catalogs.find(tag.catalog);
		if (entry != g_backend_catalogs.end() && entry->second.generation == tag.generation) {
			return;
		}
		// Kept with its pid so a failed attach is still cleaned up.
		g_backend_catalogs[tag.catalog] = {tag.pid, ""};
	}
	// Not on the session's connection: its transaction could roll the attach back.
	duckdb::Connection attach(*con.context->db);
	pgddb::WorkerSessionAlias alias(*con.context, *attach.context);
	auto name = duckdb::SQLIdentifier::ToString(tag.catalog);
	RunOrThrow(attach, "DETACH DATABASE IF EXISTS " + name);
	RunOrThrow(attach, "ATTACH 'ducklake:" PGDUCKLAKE_DUCKDB_CATALOG ":' AS " + name +
	                       " (METADATA_SCHEMA " PGDUCKLAKE_PG_SCHEMA_QUOTED
	                       ", METADATA_CATALOG " PGDUCKLAKE_DUCKDB_CATALOG ")");
	std::lock_guard<std::mutex> lock(g_backend_catalogs_mutex);
	g_backend_catalogs[tag.catalog] = {tag.pid, tag.generation};
}

/* Main thread, inside a transaction: drop the attaches of backends that exited. */
void
DetachDeadBackendCatalogs() {
	std::vector<std::string> dead;
	{
		std::lock_guard<std::mutex> lock(g_backend_catalogs_mutex);
		for (auto entry = g_backend_catalogs.begin(); entry != g_backend_catalogs.end();) {
			if (BackendPidGetProc(entry->second.pid) != NULL) {
				++entry;
				continue;
			}
			dead.push_back(entry->first);
			entry = g_backend_catalogs.erase(entry);
		}
	}
	if (dead.empty()) {
		return;
	}
	duckdb::Connection con(DuckDBManager::Get().GetDatabase());
	for (auto &catalog : dead) {
		RunOrThrow(con, "DETACH DATABASE IF EXISTS " + duckdb::SQLIdentifier::ToString(catalog));
	}
}

} // namespace

void
DuckLakeWorker::ConfigureSession(duckdb::Connection &con, const pgddb::QueryFrame &frame) {
	EnsureBackendCatalog(con, ParseBackendTag(frame.backend_tag));
	// The connection is the backend's: a table path set for an earlier statement must not last.
	RunOrThrow(con, "RESET ducklake_default_table_path");
	pgddb::DuckdbWorker::ConfigureSession(con, frame);
}

/* Messages name the DuckLake like in-process ones; both names have the same length, so error carets stay put. */
void
DuckLakeWorker::RewriteText(const pgddb::QueryFrame &frame, std::string &message) {
	const std::string catalog = ParseBackendTag(frame.backend_tag).catalog;
	const std::string name = PGDUCKLAKE_DUCKDB_CATALOG;
	message = duckdb::StringUtil::Replace(message, catalog, name);
	// A query excerpt may start or end inside the name.
	for (size_t cut = 1; cut < name.size(); cut++) {
		message =
		    duckdb::StringUtil::Replace(message, "..." + catalog.substr(cut) + ".", "..." + name.substr(cut) + ".");
		message = duckdb::StringUtil::Replace(message, catalog.substr(0, cut) + "...", name.substr(0, cut) + "...");
	}
}

std::string
SessionCatalogName(duckdb::ClientContext &context) {
	auto tag = pgddb::WorkerSessionBackendTag(context);
	return tag.empty() ? PGDUCKLAKE_DUCKDB_CATALOG : ParseBackendTag(tag).catalog;
}

BackendRows::BackendRows(duckdb::QueryResult &result) {
	RegisteredRows registered;
	registered.rows = result.TakeCollection();
	registered.names = result.GetNames();
	std::lock_guard<std::mutex> lock(g_backend_rows_mutex);
	token_ = ++g_next_backend_rows_token;
	g_backend_rows.emplace(token_, std::move(registered));
}

BackendRows::~BackendRows() {
	std::lock_guard<std::mutex> lock(g_backend_rows_mutex);
	g_backend_rows.erase(token_);
}

std::string
BackendRows::TableExpression() const {
	return "pgducklake_backend_rows(" + std::to_string(token_) + ")";
}

DuckLakeWorker::DuckLakeWorker()
    : pgddb::DuckdbWorker(Settings {"pg_ducklake duckdb worker", "pg_ducklake", "pgducklake_duckdb_worker_main",
                                    &max_worker_sessions, &worker_page_size, &worker_arena_pages,
                                    &worker_reserved_pages}) {
}

DuckLakeWorker &
DuckLakeWorker::Get() {
	static DuckLakeWorker instance;
	return instance;
}

duckdb::DuckDB &
DuckLakeWorker::Prime() {
	// GetConnection runs RefreshConnectionState: secrets and the table path.
	auto &manager = DuckDBManager::Get();
	manager.GetConnection();
	RegisterBackendRowsFunction(*manager.GetDatabase().instance);
	OverrideQueryFunction(*manager.GetDatabase().instance);
	return manager.GetDatabase();
}

static void
RefreshWorkerConnection() {
	DuckDBManager::Get().GetConnection();
	DetachDeadBackendCatalogs();
}

/* Re-applies SERVER / USER MAPPING changes (the syscache callbacks mark the
 * secrets stale) to the shared engine before a session starts. Failures only warn. */
void
DuckLakeWorker::BeforeSession() {
	StartTransactionCommand();
	PushActiveSnapshot(GetTransactionSnapshot());
	AcceptInvalidationMessages();

	volatile bool ok = false;
	PG_TRY();
	{
		InvokeCPPFunc(RefreshWorkerConnection);
		ok = true;
	}
	PG_CATCH();
	{
		MemoryContext saved = MemoryContextSwitchTo(TopMemoryContext);
		ErrorData *edata = CopyErrorData();
		FlushErrorState();
		MemoryContextSwitchTo(saved);
		elog(WARNING, "pg_ducklake duckdb worker: failed to refresh connection state: %s",
		     edata->message ? edata->message : "unknown");
		FreeErrorData(edata);
	}
	PG_END_TRY();

	if (ok) {
		PopActiveSnapshot();
		CommitTransactionCommand();
	} else {
		AbortCurrentTransaction();
	}
}

/* Backend, inside the dispatching statement: run the worker's metadata SQL over
 * SPI exactly like the in-process path and ship back the materialized result. */
/* The worker waits for this backend's reply; a statement dispatched now would wait for the worker. */
static bool serving_request = false;

bool
ServingWorkerRequest() {
	return serving_request;
}

std::string
DuckLakeWorker::ServeRequest(const std::string &request) {
	if (request.empty()) {
		throw duckdb::IOException("empty duckdb worker request");
	}
	duckdb::string sql = request.substr(1);
	duckdb::unique_ptr<duckdb::QueryResult> result;
	serving_request = true;
	struct Served {
		~Served() {
			serving_request = false;
		}
	} served;
	switch (request[0]) {
	case WORKER_REQUEST_QUERY:
		result = ExecuteMetadataQueryLocally(sql);
		break;
	case WORKER_REQUEST_COMMIT:
		try {
			result = ExecuteMetadataCommitLocally(sql);
		} catch (const std::exception &ex) {
			result = duckdb::make_uniq<duckdb::QueryResult>(duckdb::ErrorData(ex));
		}
		break;
	default:
		throw duckdb::IOException("unknown duckdb worker request kind %d", (int)request[0]);
	}
	return pgddb::EncodeQueryResult(*result);
}

/* Set by the transaction's first dispatched write; from then on all its DuckDB statements run in the worker. */
static bool worker_transaction_open = false;

bool
WorkerTransactionOpen() {
	return worker_transaction_open;
}

/* Only statements that need nothing from this backend except DuckLake metadata go to the worker. */
static bool
ShouldDispatch(const Query *query) {
	if (!use_shared_worker || pgddb::InDuckdbWorker()) {
		return false;
	}
	if (query->hasModifyingCTE) {
		return false;
	}
	if (IsInParallelMode() || RecoveryInProgress()) {
		return false;
	}
	// A transaction this backend's engine has open pins its own DuckLake snapshot.
	if (DuckDBManager::IsInitialized()) {
		auto *connection = DuckDBManager::Get().GetConnectionUnsafe();
		if (connection && connection->context->transaction.HasActiveTransaction()) {
			return false;
		}
	}
	// Heap, temp and ducklake FDW tables and ducklake-only functions need this backend's engine.
	if (backend_duckdb && QueryReferencesDucklakeOnlyFunc(query)) {
		return false;
	}
	return !pgddb::ContainsPostgresTable((Node *)query, NULL);
}

/* This backend's attach in the worker. Same length as the in-process catalog name (see RewriteText). */
static const char *
BackendCatalogName() {
	static char name[sizeof(PGDUCKLAKE_DUCKDB_CATALOG)];
	if (name[0] == '\0') {
		static const char digits[] = "0123456789abcdefghijklmnopqrstuvwxyz";
		size_t length = sizeof(name) - 1;
		memcpy(name, "pgdl", 4);
		uint32 pid = (uint32)MyProcPid;
		for (size_t i = length; i > 4; i--) {
			name[i - 1] = digits[pid % 36];
			pid /= 36;
		}
		name[length] = '\0';
	}
	return name;
}

/* The attach may have cached metadata this transaction wrote; bumped when such a transaction aborts. */
static uint64 backend_catalog_generation = 0;
static bool dispatched_after_write = false;
static bool worker_catalog_stale = false;

void
InvalidateWorkerCatalog() {
	worker_catalog_stale = true;
}

static pgddb::QueryFrame
WorkerFrame(std::string sql) {
	if (worker_catalog_stale) {
		worker_catalog_stale = false;
		backend_catalog_generation++;
	}
	pgddb::QueryFrame frame;
	frame.sql = std::move(sql);
	frame.backend_tag =
	    duckdb::StringUtil::Format("%s:%d:%lld.%llu", BackendCatalogName(), (int)MyProcPid, (long long)MyStartTimestamp,
	                               (unsigned long long)backend_catalog_generation);
	frame.in_transaction = worker_transaction_open;
	frame.settings.emplace_back("TimeZone", duckdb::Value(pgddb::pg::GetConfigOption("TimeZone")));
	auto table_path = DuckDBManager::DesiredTablePath();
	if (!table_path.empty()) {
		frame.settings.emplace_back("ducklake_default_table_path", duckdb::Value(table_path));
	}
	return frame;
}

static bool
BackendEngineInTransaction() {
	if (!DuckDBManager::IsInitialized()) {
		return false;
	}
	auto *connection = DuckDBManager::Get().GetConnectionUnsafe();
	return connection && connection->context->transaction.HasActiveTransaction();
}

bool
RunsInWorker() {
	return use_shared_worker && !creating_extension && !pgddb::InDuckdbWorker() && !BackendEngineInTransaction();
}

duckdb::unique_ptr<duckdb::QueryResult>
QueryInWorker(const std::string &sql) {
	std::string text = RenameCatalog(sql, BackendCatalogName());
	if (!worker_transaction_open && IsSubTransaction()) {
		throw duckdb::NotImplementedException("SAVEPOINT and subtransactions are not supported in DuckDB");
	}
	bool begins = !worker_transaction_open && IsInTransactionBlock(true);
	worker_transaction_open |= begins;
	pgddb::QueryFrame frame = WorkerFrame(std::move(text));
	frame.begins_transaction = begins;

	auto remote = DuckLakeWorker::Get().Dispatch(std::move(frame));
	auto &schema = remote->Schema();
	duckdb::vector<duckdb::Identifier> names;
	for (auto &column : schema.names) {
		names.emplace_back(column);
	}
	// The schema of a statement the worker binds only when it runs has no usable types.
	duckdb::unique_ptr<duckdb::ColumnDataCollection> collection;
	while (auto chunk = remote->Fetch()) {
		if (!collection) {
			collection = duckdb::make_uniq<duckdb::ColumnDataCollection>(duckdb::Allocator::DefaultAllocator(),
			                                                             chunk->GetTypes());
		}
		collection->Append(*chunk);
	}
	if (!collection) {
		collection =
		    duckdb::make_uniq<duckdb::ColumnDataCollection>(duckdb::Allocator::DefaultAllocator(), schema.types);
	}
	return duckdb::make_uniq<duckdb::QueryResult>(duckdb::StatementType::SELECT_STATEMENT,
	                                              duckdb::StatementProperties(), std::move(names),
	                                              std::move(collection), duckdb::ClientProperties());
}

/* The worker commits; DuckLake's metadata writes come back and join this transaction. */
void
CommitWorkerTransaction() {
	auto result = DuckLakeWorker::Get().Dispatch(WorkerFrame("COMMIT"));
	worker_transaction_open = false;
	result->Schema();
	while (result->Fetch()) {
	}
	ResetDirectInsertCaches();
}

static void
BackendCatalogXactCallback(XactEvent event, void *) {
	if (event == XACT_EVENT_PRE_COMMIT && worker_transaction_open) {
		InvokeCPPFunc(CommitWorkerTransaction);
	}
	if (event == XACT_EVENT_ABORT && dispatched_after_write) {
		backend_catalog_generation++;
	}
	if (event == XACT_EVENT_ABORT || event == XACT_EVENT_COMMIT) {
		serving_request = false;
		dispatched_after_write = false;
		worker_transaction_open = false;
	}
}

static void
BackendCatalogSubXactCallback(SubXactEvent event, SubTransactionId, SubTransactionId, void *) {
	if (event == SUBXACT_EVENT_ABORT_SUB && dispatched_after_write) {
		backend_catalog_generation++;
	}
}

static std::string
DeparseForWorker(const Query *query) {
	std::string sql;
	SetDeparseCatalog(BackendCatalogName());
	PG_TRY();
	{
		sql = pgddb::DeparseQuery(query);
	}
	PG_FINALLY();
	{
		SetDeparseCatalog(nullptr);
	}
	PG_END_TRY();
	return sql;
}

/* pgddb_dispatch_hook; nullptr = in-process. */
static duckdb::unique_ptr<pgddb::RemoteResult>
DispatchToWorker(const Query *query, ParamListInfo params, const char *sql_prefix, bool describe_only) {
	if (!ShouldDispatch(query)) {
		if (worker_transaction_open) {
			throw duckdb::NotImplementedException(
			    "this transaction already wrote DuckLake tables in the shared worker, and this statement needs "
			    "DuckDB in the backend; set ducklake.use_shared_worker = off before the transaction's first "
			    "DuckLake write");
		}
		return nullptr;
	}
	bool explains = sql_prefix && sql_prefix[0] != '\0';
	bool writes = query->commandType != CMD_SELECT && !describe_only && (!explains || strstr(sql_prefix, "ANALYZE"));
	if (writes && IsSubTransaction()) {
		throw duckdb::NotImplementedException("SAVEPOINT and subtransactions are not supported in DuckDB");
	}
	// Like in-process: a ducklake-only function (it may write, even while it is bound) is planned and run
	// in a transaction that ends with this one.
	bool forces_transaction = QueryReferencesDucklakeOnlyFunc(query);

	std::string sql = DeparseForWorker(query);
	if (explains) {
		sql = std::string(sql_prefix) + " " + sql;
	}
	if (TransactionIdIsValid(GetTopTransactionIdIfAny())) {
		dispatched_after_write = true;
	}
	/* Like in-process: a write outside a transaction block commits with its statement. */
	bool begins = !worker_transaction_open && (forces_transaction || (writes && IsInTransactionBlock(true)));
	worker_transaction_open |= begins;

	pgddb::QueryFrame frame = WorkerFrame(std::move(sql));
	frame.begins_transaction = begins;
	frame.rewrite_output = explains;
	frame.describe_only = describe_only;
	frame.params = pgddb::DispatchParameters(params);
	return DuckLakeWorker::Get().Dispatch(std::move(frame));
}

void
InitDuckdbWorker() {
	DuckLakeWorker::Get().Init();
	pgddb::pgddb_dispatch_hook = DispatchToWorker;
	RegisterXactCallback(BackendCatalogXactCallback, nullptr);
	RegisterSubXactCallback(BackendCatalogSubXactCallback, nullptr);
}

} // namespace pgducklake

extern "C" {

PGDLLEXPORT void
pgducklake_duckdb_worker_main(Datum main_arg) {
	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, die);
	BackgroundWorkerUnblockSignals();

	// Main connects to the database itself and never returns.
	try {
		pgducklake::DuckLakeWorker::Get().Main(DatumGetObjectId(main_arg));
	} catch (const std::exception &e) {
		elog(FATAL, "pg_ducklake duckdb worker: %s", pgducklake::DuckDBErrorMessage(e).c_str());
	}
}

/* ducklake.worker_stats(): one row; the worker columns are NULL while none is registered for this database. */
DECLARE_PG_FUNCTION(ducklake_worker_stats) {
	ReturnSetInfo *rsinfo = (ReturnSetInfo *)fcinfo->resultinfo;
	if (!rsinfo || !IsA(rsinfo, ReturnSetInfo) || !(rsinfo->allowedModes & SFRM_Materialize)) {
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("worker_stats must be called in a materializing set context")));
	}

	TupleDesc tupdesc;
	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE) {
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("return type must be a row type")));
	}

	MemoryContext old_context = MemoryContextSwitchTo(rsinfo->econtext->ecxt_per_query_memory);
	Tuplestorestate *tupstore = tuplestore_begin_heap(true, false, work_mem);
	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = tupstore;
	rsinfo->setDesc = BlessTupleDesc(tupdesc);
	MemoryContextSwitchTo(old_context);

	pgddb::DuckdbWorker::Stats stats = {};
	bool registered = pgducklake::DuckLakeWorker::Get().GetStats(stats);
	Datum values[4] = {Int32GetDatum(stats.pid), Int32GetDatum(stats.active_sessions),
	                   Int64GetDatum((int64)stats.total_sessions),
	                   BoolGetDatum(pgducklake::DuckDBManager::IsInitialized())};
	bool nulls[4] = {!registered, !registered, !registered, false};
	tuplestore_putvalues(tupstore, rsinfo->setDesc, values, nulls);
	return (Datum)0;
}

} // extern "C"
