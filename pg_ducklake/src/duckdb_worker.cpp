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
#include "pgducklake/ducklake_fdw.hpp"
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
#include <duckdb/common/string_util.hpp>
#include <duckdb/common/types/column/column_data_collection.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/main/database_manager.hpp>
#include <duckdb/parser/parsed_data/create_table_function_info.hpp>
#include <duckdb/main/query_result.hpp>
#include <duckdb/parser/statement/attach_statement.hpp>
#include <duckdb/parser/statement/detach_statement.hpp>
#include <duckdb/parser/statement/prepare_statement.hpp>
#include <duckdb/parser/statement/set_statement.hpp>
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

/* pgducklake_metadata_table(name): a DuckLake metadata table, read by the session's backend. */
duckdb::unique_ptr<duckdb::FunctionData>
MetadataTableBind(duckdb::ClientContext &context, duckdb::TableFunctionBindInput &input,
                  duckdb::vector<duckdb::LogicalType> &return_types, duckdb::vector<duckdb::Identifier> &names) {
	std::string request(1, WORKER_REQUEST_TABLE);
	request += input.inputs[0].GetValue<std::string>();
	auto rows = pgddb::DecodeQueryResult(pgddb::WorkerSessionRequest(context, request));
	if (rows->HasError()) {
		rows->ThrowError();
	}
	auto bind_data = duckdb::make_uniq<BackendRowsBindData>();
	names = rows->GetNames();
	bind_data->rows = rows->TakeCollection();
	return_types = bind_data->rows->Types();
	return std::move(bind_data);
}

void
RegisterBackendRowsFunction(duckdb::DatabaseInstance &db) {
	auto &catalog = duckdb::Catalog::GetSystemCatalog(db);
	auto transaction = duckdb::CatalogTransaction::GetSystemTransaction(db);
	duckdb::TableFunction function("pgducklake_backend_rows", {duckdb::LogicalType::UBIGINT}, BackendRowsScan,
	                               BackendRowsBind, BackendRowsInit);
	duckdb::CreateTableFunctionInfo info(function);
	catalog.CreateTableFunction(transaction, info);
	duckdb::TableFunction metadata_table("pgducklake_metadata_table", {duckdb::LogicalType::VARCHAR}, BackendRowsScan,
	                                     MetadataTableBind, BackendRowsInit);
	duckdb::CreateTableFunctionInfo metadata_table_info(metadata_table);
	catalog.CreateTableFunction(transaction, metadata_table_info);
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

/* A backend tag is "<catalog>:<pid>:<generation>:<attach options>"; the backend changes the generation to ask
 * for a fresh attach. */
struct BackendTag {
	std::string catalog;
	int pid;
	std::string generation;
	std::string attach_options;
};

BackendTag
ParseBackendTag(const std::string &tag) {
	auto catalog_end = tag.find(':');
	auto pid_end = tag.find(':', catalog_end + 1);
	auto generation_end = tag.find(':', pid_end + 1);
	if (catalog_end == std::string::npos || pid_end == std::string::npos || generation_end == std::string::npos) {
		throw duckdb::IOException("malformed duckdb worker backend tag");
	}
	return {tag.substr(0, catalog_end), std::stoi(tag.substr(catalog_end + 1, pid_end - catalog_end - 1)),
	        tag.substr(pid_end + 1, generation_end - pid_end - 1), tag.substr(generation_end + 1)};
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
	                       " (METADATA_SCHEMA " PGDUCKLAKE_PG_SCHEMA_QUOTED ", METADATA_CATALOG " + name +
	                       tag.attach_options + ")");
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
	// The connection outlives the statement; a table path it was given earlier must not.
	bool has_table_path = false;
	for (auto &setting : frame.settings) {
		has_table_path |= setting.first == "ducklake_default_table_path";
	}
	if (!has_table_path) {
		RunOrThrow(con, "RESET SESSION ducklake_default_table_path");
	}
	pgddb::DuckdbWorker::ConfigureSession(con, frame);
}

namespace {

bool
IsSharedCatalogName(const std::string &name) {
	auto lower = duckdb::StringUtil::Lower(name);
	return lower == PGDUCKLAKE_DUCKDB_CATALOG || lower == "pgduckdb" || lower == "system" || lower == "temp" ||
	       (lower.size() == strlen(PGDUCKLAKE_DUCKDB_CATALOG) && duckdb::StringUtil::StartsWith(lower, "pgdl"));
}

bool
SettingHasSessionScope(duckdb::ClientContext &context, const duckdb::Identifier &name) {
	auto option = duckdb::DBConfig::GetOptionByName(name);
	if (option) {
		if (option->default_value) {
			return option->scope != duckdb::SettingScopeTarget::GLOBAL_ONLY;
		}
		return option->set_local != nullptr;
	}
	duckdb::ExtensionOption extension_option;
	if (duckdb::DBConfig::GetConfig(context).TryGetExtensionOption(name, extension_option)) {
		return extension_option.supports_session;
	}
	// Unknown here: DuckDB resolves it (or fails) at the session scope forced below.
	return true;
}

} // namespace

/*
 * The engine is shared, so a statement a user wrote may only change the state
 * of its backend's connection: SET and RESET are forced to the session scope
 * and refused for settings that have none, and the catalogs backends rely on
 * cannot be attached or detached.
 */
void
DuckLakeWorker::VetStatement(duckdb::Connection &con, const pgddb::QueryFrame &frame, duckdb::SQLStatement &statement) {
	if (!frame.user_sql) {
		return;
	}
	switch (statement.type) {
	case duckdb::StatementType::SET_STATEMENT: {
		auto &set = statement.Cast<duckdb::SetStatement>();
		if (set.scope == duckdb::SetScope::VARIABLE) {
			return;
		}
		if (!SettingHasSessionScope(*con.context, set.name)) {
			throw duckdb::NotImplementedException(
			    "DuckDB setting \"%s\" has no session scope: in the shared DuckDB worker it would change the "
			    "queries of every backend, so it cannot be changed with ducklake.use_shared_worker = on",
			    set.name.GetIdentifierName());
		}
		set.scope = duckdb::SetScope::SESSION;
		return;
	}
	case duckdb::StatementType::ATTACH_STATEMENT:
	case duckdb::StatementType::DETACH_STATEMENT: {
		bool attaches = statement.type == duckdb::StatementType::ATTACH_STATEMENT;
		auto &name = attaches ? statement.Cast<duckdb::AttachStatement>().info->name
		                      : statement.Cast<duckdb::DetachStatement>().info->name;
		if (IsSharedCatalogName(name.GetIdentifierName())) {
			throw duckdb::NotImplementedException(
			    "cannot %s database \"%s\": the shared DuckDB worker manages it (ducklake.use_shared_worker = on)",
			    attaches ? "attach" : "detach", name.GetIdentifierName());
		}
		return;
	}
	case duckdb::StatementType::PREPARE_STATEMENT:
		VetStatement(con, frame, *statement.Cast<duckdb::PrepareStatement>().statement);
		return;
	default:
		return;
	}
}

/* Messages name the DuckLake like in-process ones; both names have the same length, so error carets stay put. */
void
DuckLakeWorker::RewriteText(const pgddb::QueryFrame &frame, std::string &message) {
	message =
	    duckdb::StringUtil::Replace(message, ParseBackendTag(frame.backend_tag).catalog, PGDUCKLAKE_DUCKDB_CATALOG);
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
	return manager.GetDatabase();
}

static void
RefreshWorkerConnection() {
	auto &manager = DuckDBManager::Get();
	manager.GetConnection();
	// The worker may have started before its database had a DuckLake.
	if (!duckdb::DatabaseManager::Get(*manager.GetDatabase().instance).GetDatabase(PGDUCKLAKE_DUCKDB_CATALOG) &&
	    PgDuckLakeMetadataManager::IsInitialized()) {
		ducklake_attach_catalog();
	}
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
	case WORKER_REQUEST_TABLE:
		result = ReadMetadataTableLocally(sql);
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
	// Without an engine here, the worker also reads the DuckLakes that foreign servers name.
	pgddb::RelationPredicate in_worker = IsDucklakeForeignTable;
	return !pgddb::ContainsPostgresTable((Node *)query, backend_duckdb ? nullptr : &in_worker);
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

static uint32 worker_connection_epoch = 0;

void
ResetWorkerSession() {
	worker_connection_epoch++;
	worker_catalog_stale = true;
}

static std::string backend_attach_options;

static pgddb::QueryFrame
WorkerFrame(std::string sql) {
	if (worker_catalog_stale) {
		worker_catalog_stale = false;
		backend_catalog_generation++;
	}
	pgddb::QueryFrame frame;
	frame.sql = std::move(sql);
	frame.backend_tag = duckdb::StringUtil::Format(
	    "%s:%d:%lld.%llu:%s", BackendCatalogName(), (int)MyProcPid, (long long)MyStartTimestamp,
	    (unsigned long long)backend_catalog_generation, backend_attach_options);
	frame.in_transaction = worker_transaction_open;
	frame.connection_epoch = worker_connection_epoch;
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
	return use_shared_worker && (!creating_extension || !backend_duckdb) && !pgddb::InDuckdbWorker() &&
	       !BackendEngineInTransaction();
}

static bool
IsIdentifierChar(char c) {
	return isalnum((unsigned char)c) || c == '_';
}

duckdb::unique_ptr<duckdb::QueryResult>
QueryInWorker(const std::string &sql, bool user_sql) {
	const std::string name = PGDUCKLAKE_DUCKDB_CATALOG;
	std::string text;
	for (size_t i = 0; i < sql.size();) {
		bool match = sql.compare(i, name.size(), name) == 0 && (i == 0 || !IsIdentifierChar(sql[i - 1])) &&
		             (i + name.size() == sql.size() || !IsIdentifierChar(sql[i + name.size()]));
		text += match ? std::string(BackendCatalogName()) : std::string(1, sql[i]);
		i += match ? name.size() : 1;
	}
	if (!worker_transaction_open && IsSubTransaction()) {
		throw duckdb::NotImplementedException("SAVEPOINT and subtransactions are not supported in DuckDB");
	}
	bool begins = !worker_transaction_open && IsInTransactionBlock(true);
	worker_transaction_open |= begins;
	pgddb::QueryFrame frame = WorkerFrame(std::move(text));
	frame.begins_transaction = begins;
	frame.user_sql = user_sql;

	auto remote = DuckLakeWorker::Get().Dispatch(std::move(frame));
	auto &schema = remote->Schema();
	duckdb::vector<duckdb::Identifier> names;
	for (auto &column : schema.names) {
		names.emplace_back(column);
	}
	auto collection =
	    duckdb::make_uniq<duckdb::ColumnDataCollection>(duckdb::Allocator::DefaultAllocator(), schema.types);
	while (auto chunk = remote->Fetch()) {
		collection->Append(*chunk);
	}
	return duckdb::make_uniq<duckdb::QueryResult>(duckdb::StatementType::SELECT_STATEMENT,
	                                              duckdb::StatementProperties(), std::move(names),
	                                              std::move(collection), duckdb::ClientProperties());
}

void
ReattachWorkerCatalog(const std::string &attach_options) {
	worker_catalog_stale = true;
	// The attach is undone with the transaction that made it.
	dispatched_after_write = true;
	backend_attach_options = attach_options;
	try {
		QueryInWorker("SELECT 1");
	} catch (...) {
		backend_attach_options.clear();
		worker_catalog_stale = true;
		throw;
	}
	backend_attach_options.clear();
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

	std::string sql = DeparseForWorker(query);
	if (explains) {
		sql = std::string(sql_prefix) + " " + sql;
	}
	if (TransactionIdIsValid(GetTopTransactionIdIfAny())) {
		dispatched_after_write = true;
	}
	/* Like in-process: a write outside a transaction block commits with its statement. */
	bool begins = writes && !worker_transaction_open && IsInTransactionBlock(true);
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
