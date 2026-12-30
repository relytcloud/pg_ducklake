#include "pgducklake/constants.hpp"
#include "pgducklake/direct_insert/direct_insert.hpp"
#include "pgducklake/ducklake_secret.hpp"
#include "pgducklake/duckdb_manager.hpp"
#include "pgducklake/duckdb_worker.hpp"
#include "pgducklake/file_access.hpp"
#include "pgducklake/functions.hpp"
#include "pgducklake/guc.hpp"
#include "pgducklake/metadata_schema.hpp"
#include "pgducklake/pgducklake_metadata_manager.hpp"

#include <algorithm>
#include <climits>
#include <cstring>
#include <filesystem>

#include "pgddb/pg/error_data.hpp"
#include "pgddb/pg/transactions.hpp"
#include "pgddb/utility/signal_guard.hpp"
#include "pgddb/worker/duckdb_worker.hpp"

#include <duckdb/common/local_file_system.hpp>
#include <duckdb/common/virtual_file_system.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/main/attached_database.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/main/database_manager.hpp>
#include <duckdb/main/extension.hpp>
#include <duckdb/main/settings.hpp>
#include <duckdb/parallel/task_scheduler.hpp>
#include <duckdb/parser/keyword_helper.hpp>
#include <ducklake_extension.hpp>
#include <storage/ducklake_catalog.hpp>

extern "C" {
#include "postgres.h"

#include "catalog/namespace.h"
#include "catalog/pg_type.h"
#include "commands/extension.h"
#include "common/file_utils.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "nodes/pg_list.h"
#include "storage/bufmgr.h"
#include "storage/fd.h"
#include "utils/builtins.h"
#include "utils/elog.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/syscache.h"

#include "pgddb/pgddb_ruleutils.h"
}

#include "pgddb/utility/cpp_wrapper.hpp"

void
ducklake_attach_catalog(bool migrate) {
	duckdb::string options;
	if (migrate) {
		options += ", DUCKLAKE_VERSION '1.1', AUTOMATIC_MIGRATION true";
	} else if (creating_extension && !pgducklake::PgDuckLakeMetadataManager::IsInitialized()) {
		/* First-time init: pass DATA_PATH so DuckLake stores it in catalog metadata. */
		auto data_path = pgducklake::DatabaseDataDirectory();
		try {
			std::filesystem::create_directories(data_path);
		} catch (const std::filesystem::filesystem_error &e) {
			ereport(ERROR, (errcode(ERRCODE_IO_ERROR), errmsg("failed to create DuckLake data directory \"%s\": %s",
			                                                  data_path.c_str(), e.what())));
		}
		options += ", DATA_PATH '" + data_path + "'";
		/* The base install script creates a 1.0-format lake; the 1.1.0 upgrade script migrates it. */
		options += ", DUCKLAKE_VERSION '1.0'";
	}
	/* Other attaches omit DATA_PATH so DuckLake reads it from stored
	 * metadata, avoiding mismatch if the path was changed (e.g. to an S3 bucket). */
	try {
		pgducklake::ReattachWorkerCatalog(options);
	} catch (const std::exception &e) {
		ereport(ERROR, (pgducklake::DuckDBErrorFields(e),
		                errmsg("Failed to attach DuckLake catalog: %s", pgducklake::DuckDBErrorMessage(e).c_str())));
	}
}

class PostgresScannerExtension : public duckdb::Extension {
public:
	std::string
	Name() override {
		return "postgres_scanner";
	}
	void Load(duckdb::ExtensionLoader &loader) override;
};

namespace pgducklake {

void
DuckDBManager::ConfigureDatabase(duckdb::DBConfig &config) {
	config.file_system = duckdb::make_uniq<duckdb::VirtualFileSystem>(CreateWorkerFileSystem());
}

void
DuckDBManager::OnPostInit(duckdb::ClientContext &context) {
	// httpfs et al. are not bundled; auto-install+load them on first use so
	// remote read_csv/read_parquet and s3:// paths work without a manual LOAD.
	DuckDBQueryOrThrow(context, "SET autoinstall_known_extensions = true");
	DuckDBQueryOrThrow(context, "SET autoload_known_extensions = true");

	database->LoadStaticExtension<duckdb::DucklakeExtension>();
	database->LoadStaticExtension<PostgresScannerExtension>();
	// postgres_scanner's thread-local cache can pin every pooled connection to
	// DuckDB scheduler threads, starving later binder work on the session threads.
	DuckDBQueryOrThrow(context, "SET pg_pool_enable_thread_local_cache = false");
	pgducklake::RegisterDucklakeFunctions(*context.db);

	// The worker can start before its database has a DuckLake; it attaches once there is one.
	if (PgDuckLakeMetadataManager::IsInitialized()) {
		AttachDuckLake();
	}
}

/* METADATA_CATALOG points the metadata connection's search path at the
 * pgducklake catalog itself, since pg_ducklake keeps metadata in PostgreSQL
 * rather than a separate DuckDB database, so DuckDB-native queries resolve
 * system functions through normal catalog search. */
void
DuckDBManager::AttachDuckLake() {
	// The attach reads DuckLake metadata over SPI, so no scheduler thread may take its tasks.
	auto &instance = *database->instance;
	auto &scheduler = duckdb::TaskScheduler::GetScheduler(instance);
	auto &config = duckdb::DBConfig::GetConfig(instance);
	auto external_threads = duckdb::Settings::Get<duckdb::ExternalThreadsSetting>(config);
	auto set_threads = [&](duckdb::idx_t threads) {
		// New scheduler threads inherit this thread's signal mask.
		pgddb::ThreadSignalBlockGuard guard;
		scheduler.SetThreads(threads, external_threads);
		scheduler.RelaunchThreads();
	};
	set_threads(1);
	try {
		duckdb::string metadata_schema = MetadataSchemaName();
		PgDuckLakeMetadataManager::SetAttachedSchema(metadata_schema);
		DuckDBQueryOrThrow(*connection->context,
		                   "ATTACH 'ducklake:" PGDUCKLAKE_DUCKDB_CATALOG ":' AS " PGDUCKLAKE_DUCKDB_CATALOG
		                   " (METADATA_SCHEMA " +
		                       duckdb::SQLString::ToString(metadata_schema) +
		                       ", METADATA_CATALOG " PGDUCKLAKE_DUCKDB_CATALOG ")");
	} catch (...) {
		set_threads(config.options.maximum_threads);
		throw;
	}
	set_threads(config.options.maximum_threads);
	RegisterDataPathUser(BaseCatalogDataPath());
}

std::string
DuckDBManager::BaseCatalogDataPath() {
	auto catalog = duckdb::DatabaseManager::Get(*database->instance).GetDatabase(PGDUCKLAKE_DUCKDB_CATALOG);
	return catalog ? catalog->GetCatalog().Cast<duckdb::DuckLakeCatalog>().DataPath() : "";
}

void
DuckDBManager::RefreshConnectionState(duckdb::ClientContext &context) {
	if (azure_transport_option_type && azure_transport_option_type[0] != '\0' && database->ExtensionIsLoaded("azure")) {
		DuckDBQueryOrThrow(context, "SET azure_transport_option_type = " +
		                                duckdb::KeywordHelper::WriteQuoted(azure_transport_option_type));
	}

	// Re-emit S3/Azure secrets from the catalog when a SERVER/USER MAPPING changed.
	if (!secrets_valid_) {
		DropSecrets(context);
		LoadSecrets(context);
		secrets_valid_ = true;
	}
}

void
DuckDBManager::LoadSecrets(duckdb::ClientContext &context) {
	auto queries = InvokeCPPFunc(pgducklake::ListCreateSecretQueries);
	ListCell *lc;
	foreach (lc, queries) {
		QueryOrThrow(context, (const char *)lfirst(lc));
	}
}

void
DuckDBManager::DropSecrets(duckdb::ClientContext &context) {
	auto secrets = QueryOrThrow(context, "SELECT name FROM duckdb_secrets() WHERE name LIKE 'pgducklake_secret_%';");
	while (auto chunk = secrets->Fetch()) {
		for (size_t i = 0, s = chunk->size(); i < s; ++i) {
			QueryOrThrow(context, duckdb::StringUtil::Format("DROP SECRET %s;", chunk->GetValue(0, i).ToString()));
		}
	}
}

void
DuckDBManager::InvalidateSecretsIfInitialized() {
	if (instance_ && instance_->database) {
		instance_->secrets_valid_ = false;
	}
}

static bool has_table_path_override = false;
static std::string table_path_override;

void
DuckDBManager::SetTablePathOverride(const std::string &path) {
	has_table_path_override = true;
	table_path_override = path;
}

void
DuckDBManager::ClearTablePathOverride() {
	has_table_path_override = false;
	table_path_override.clear();
}

std::string
DuckDBManager::DesiredTablePath() {
	if (has_table_path_override) {
		return table_path_override;
	}
	return default_table_path ? default_table_path : "";
}

} // namespace pgducklake

namespace pgducklake {

duckdb::unique_ptr<DuckDBManager> DuckDBManager::instance_;

/* DuckDB hands even a lone task to a scheduler thread, so the priming ATTACH
 * (whose DuckLake metadata SQL must stay on the worker main thread) runs with
 * one thread and ducklake.worker_threads is applied afterwards. */
static void
SetWorkerThreads(duckdb::ClientContext &context) {
	// New scheduler threads inherit this thread's signal mask.
	pgddb::ThreadSignalBlockGuard guard;
	if (worker_threads > 0) {
		DuckDBQueryOrThrow(context, "SET threads = " + std::to_string(worker_threads));
	} else {
		DuckDBQueryOrThrow(context, "RESET threads");
	}
}

/* In MiB; 0 if the memory of the system is unknown. Half of what shared_buffers leaves of the memory this
 * process may use (DuckDB reads cgroup limits), halved again for every other worker of the cluster that runs
 * when this one starts: the limits of all workers together stay below what shared_buffers leaves. */
static int
AutomaticMemoryLimit() {
	const uint64_t MiB = 1024 * 1024;
	const uint64_t minimum = 64;
	duckdb::LocalFileSystem file_system;
	uint64_t available = duckdb::DBConfig::GetSystemAvailableMemory(file_system);
	if (available == duckdb::DBConfigOptions().maximum_memory) {
		return 0;
	}
	uint64_t shared_buffers = (uint64_t)NBuffers * BLCKSZ;
	uint64_t budget = available > shared_buffers ? available - shared_buffers : 0;
	int workers = std::min(std::max(DuckLakeWorker::Get().WorkerCount(), 1), 32);
	return (int)std::min<uint64_t>(std::max((budget >> workers) / MiB, minimum), INT_MAX);
}

/* PostgreSQL removes what is left in it when the server starts, and leaves it out of base backups. */
static std::string
DefaultTempDirectory() {
	return duckdb::StringUtil::Format("%s/base/%s/%s_ducklake.%u", DataDir, PG_TEMP_FILES_DIR, PG_TEMP_FILE_PREFIX,
	                                  MyDatabaseId);
}

DuckDBManager &
DuckDBManager::Get() {
	Assert(pgddb::InDuckdbWorker());
	if (!instance_) {
		instance_ = duckdb::make_uniq<DuckDBManager>();
	}
	if (!instance_->database) {
		instance_->duckdb_threads = 1;
		instance_->duckdb_maximum_memory = worker_memory_limit > 0 ? worker_memory_limit : AutomaticMemoryLimit();
		instance_->duckdb_temp_directory =
		    strdup(worker_temp_directory[0] != '\0' ? worker_temp_directory : DefaultTempDirectory().c_str());
		instance_->Initialize();
		auto &context = *instance_->connection->context;
		SetWorkerThreads(context);
		// The worker is one process, so the limit of a process on temporary files is its limit too.
		if (temp_file_limit >= 0) {
			DuckDBQueryOrThrow(
			    context, duckdb::StringUtil::Format("SET GLOBAL max_temp_directory_size = '%dKiB'", temp_file_limit));
		}
	}
	return *instance_;
}

} // namespace pgducklake

namespace pgducklake {

/*
 * pgddb_db_and_schema_hook impl. Claims only relations on the ducklake table AM,
 * routing them to the DuckLake catalog; returns nullptr otherwise so pgddb
 * falls back to its "pgduckdb" catalog name for heap/foreign tables and views.
 */
static const char *deparse_catalog = PGDUCKLAKE_DUCKDB_CATALOG;

void
SetDeparseCatalog(const char *catalog) {
	deparse_catalog = catalog ? catalog : PGDUCKLAKE_DUCKDB_CATALOG;
}

static List *
DbAndSchemaForDucklake(const char *postgres_schema_name, const char *table_am_name) {
	if (table_am_name == nullptr || strcmp(PGDUCKLAKE_TABLE_AM, table_am_name) != 0)
		return nullptr;
	return list_make2((void *)deparse_catalog, (void *)postgres_schema_name);
}

/*
 * pgddb_function_name_hook impl: rewrites a ducklake-only function to
 * "system.main.<func_name>" so DuckDB resolves the wrapper macro registered
 * under DEFAULT_SCHEMA; returns NULL otherwise for standard name resolution.
 */
static char *
DucklakeFunctionName(Oid function_oid, bool *use_variadic_p) {
	if (!IsDucklakeOnlyFunction(function_oid))
		return nullptr;
	if (use_variadic_p)
		*use_variadic_p = false;
	char *func_name = get_func_name(function_oid);
	// ducklake.query() wraps DuckDB's built-in query() table function; deparse
	// directly rather than routing through a system.main wrapper macro.
	if (std::strcmp(func_name, "query") == 0)
		return pstrdup("query");
	return psprintf("system.main.%s", quote_identifier(func_name));
}

void
InitRuleutilsHooks() {
	Register_pgddb_db_and_schema(DbAndSchemaForDucklake); // object-scoped: ducklake table AM
	// Heap/view/foreign relations fall back to pgddb's "pgduckdb" catalog name.
	Register_pgddb_function_name(DucklakeFunctionName);
	// column_type_name (variant -> VARIANT) is a Ruleutils override in ducklake_types.cpp.
}

/*
 * Gate flipped on only around DuckLake's metadata-commit
 * BeginInternalSubTransaction (its retry loop catches unique-violations); any
 * other SAVEPOINT while the worker holds this transaction's writes is rejected below.
 */
bool allow_subtransaction = false;

void
SetAllowSubtransaction(bool allow) {
	allow_subtransaction = allow;
}

static void
DuckLakeXactCallback(XactEvent event, void * /*arg*/) {
	// An error escaping between SetAllowSubtransaction(true) and its normal
	// reset ends in an abort, so close the gate here.
	if (event == XACT_EVENT_ABORT || event == XACT_EVENT_PARALLEL_ABORT) {
		allow_subtransaction = false;
	}
}

/* The worker's DuckDB transaction cannot roll back to a savepoint. */
static void
DuckLakeSubXactCallback_Cpp(SubXactEvent event) {
	if (event == SUBXACT_EVENT_START_SUB && !allow_subtransaction && WorkerTransactionOpen()) {
		throw duckdb::NotImplementedException("SAVEPOINT is not supported in DuckDB");
	}
}

/* C boundary: the throw above must become a PG ERROR, not an uncaught C++
 * exception in a C frame. */
static void
DuckLakeSubXactCallback(SubXactEvent event, SubTransactionId /*my_subid*/, SubTransactionId /*parent_subid*/,
                        void * /*arg*/) {
	InvokeCPPFunc(DuckLakeSubXactCallback_Cpp, event);
}

void
RegisterXactCallback() {
	::pgddb::pg::RegisterXactCallback(DuckLakeXactCallback, nullptr);
	::pgddb::pg::RegisterSubXactCallback(DuckLakeSubXactCallback, nullptr);
}

duckdb::unique_ptr<duckdb::QueryResult>
DuckDBQueryOrThrow(duckdb::ClientContext &context, const std::string &query) {
	auto res = context.Query(query, duckdb::QueryParameters());
	if (res->HasError()) {
		res->ThrowError();
	}
	return res;
}

std::string
DuckDBErrorMessage(const std::exception &e) {
	const char *what = e.what();
	// QueryResult::ThrowError() exceptions carry a JSON ErrorData blob; unwrap
	// it like cpp_wrapper does. Non-duckdb exceptions keep their plain message.
	if (what && what[0] == '{') {
		return duckdb::ErrorData(what).Message();
	}
	return what ? what : "unknown error";
}

int
DuckDBErrorFields(const std::exception &e) {
	return pgddb::pg::AddErrorFields(pgddb::pg::GetErrorFields(e));
}

} // namespace pgducklake

/*
 * DuckDB admin UDFs in the ducklake schema. ducklake.query(text) has no C
 * entry point here: it is a ducklake_only_function SQL stub the planner rewrites
 * (DucklakeFunctionName) to DuckDB's query() table function.
 */
extern "C" {

PG_FUNCTION_INFO_V1(ducklake_recycle_ddb);
Datum
ducklake_recycle_ddb(PG_FUNCTION_ARGS) {
	// The worker connection may hold a DuckDB transaction tied to the current PG transaction.
	::pgddb::pg::PreventInTransactionBlock(true, "ducklake.recycle_ddb()");
	pgducklake::ResetWorkerSession();
	pgducklake::ResetDirectInsertCaches();
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(ducklake_duckdb_raw_query);
Datum
ducklake_duckdb_raw_query(PG_FUNCTION_ARGS) {
	if (PG_ARGISNULL(0))
		ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED), errmsg("query must not be NULL")));
	const char *query = text_to_cstring(PG_GETARG_TEXT_PP(0));
	try {
		pgducklake::QueryInWorker(query, true);
	} catch (const std::exception &e) {
		ereport(ERROR, (pgducklake::DuckDBErrorFields(e), errmsg("%s", pgducklake::DuckDBErrorMessage(e).c_str())));
	}
	PG_RETURN_VOID();
}

} // extern "C"
