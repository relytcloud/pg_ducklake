/*
 * Shared per-database DuckDB worker: read-only SELECTs that reference no
 * PostgreSQL relation are planned and run there, so their backend needs no
 * DuckDB instance; the DuckLake metadata SQL they need comes back as RPCs that
 * the dispatching backend answers over SPI.
 */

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
#include <duckdb/common/exception.hpp>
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
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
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

} // namespace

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
	return manager.GetDatabase();
}

static void
RefreshWorkerConnection() {
	DuckDBManager::Get().GetConnection();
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
std::string
DuckLakeWorker::ServeRequest(const std::string &request) {
	if (request.empty()) {
		throw duckdb::IOException("empty duckdb worker request");
	}
	duckdb::string sql = request.substr(1);
	duckdb::unique_ptr<duckdb::QueryResult> result;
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

/* Only read-only SELECTs that need nothing from this backend except DuckLake metadata go to the worker. */
static bool
ShouldDispatch(const Query *query) {
	if (!use_shared_worker || pgddb::InDuckdbWorker()) {
		return false;
	}
	if (query->commandType != CMD_SELECT || query->hasModifyingCTE) {
		return false;
	}
	if (IsInParallelMode() || RecoveryInProgress()) {
		return false;
	}
	// The worker's caches assume every DuckLake snapshot id names one committed
	// state, so it must never read metadata this transaction wrote.
	if (TransactionIdIsValid(GetTopTransactionIdIfAny())) {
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
	return !pgddb::ContainsPostgresTable((Node *)query, NULL) && !QueryReferencesDucklakeOnlyFunc(query);
}

/* pgddb_dispatch_hook; nullptr = in-process. */
static duckdb::unique_ptr<pgddb::RemoteResult>
DispatchToWorker(const Query *query, ParamListInfo params, const char *sql_prefix, bool describe_only) {
	if (!ShouldDispatch(query)) {
		return nullptr;
	}

	pgddb::QueryFrame frame;
	frame.sql = pgddb::DeparseQuery(query);
	if (sql_prefix && sql_prefix[0] != '\0') {
		frame.sql = std::string(sql_prefix) + " " + frame.sql;
	}
	frame.describe_only = describe_only;
	frame.params = pgddb::DispatchParameters(params);
	frame.settings.emplace_back("TimeZone", duckdb::Value(pgddb::pg::GetConfigOption("TimeZone")));
	if (default_table_path && default_table_path[0] != '\0') {
		frame.settings.emplace_back("ducklake_default_table_path", duckdb::Value(default_table_path));
	}
	return DuckLakeWorker::Get().Dispatch(std::move(frame));
}

void
InitDuckdbWorker() {
	DuckLakeWorker::Get().Init();
	pgddb::pgddb_dispatch_hook = DispatchToWorker;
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
