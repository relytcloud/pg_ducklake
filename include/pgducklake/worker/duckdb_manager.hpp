#pragma once

#include "duckdb.hpp"

#include <exception>
#include <string>

namespace pgducklake {

/* The engine of the shared duckdb worker. Backends have none: they dispatch to the worker. */
class DuckDBManager {
public:
	DuckDBManager()
	    : database(nullptr), connection(nullptr), duckdb_temp_directory(strdup("")), duckdb_maximum_memory(0),
	      duckdb_threads(1) {
	}

	// Worker only.
	static DuckDBManager &Get();

	inline duckdb::DuckDB &
	GetDatabase() {
		return *database;
	}

	duckdb::Connection *GetConnection();

	// Mark cached secrets stale (next GetConnection reloads them). No-op if the
	// instance is not yet initialized. Called from syscache invalidation.
	static void InvalidateSecretsIfInitialized();

	// Attach the worker's own "pgducklake" catalog.
	void AttachDuckLake();
	// Its data path; empty while it is not attached.
	std::string BaseCatalogDataPath();

	// Backend: per-table CREATE ... WITH (ducklake.table_path=...) override; while
	// set, statements sent to the worker carry it instead of ducklake.default_table_path.
	static void SetTablePathOverride(const std::string &path);
	static void ClearTablePathOverride();
	// The per-table override if one is set, else ducklake.default_table_path.
	static std::string DesiredTablePath();

	static duckdb::unique_ptr<duckdb::QueryResult> QueryOrThrow(duckdb::ClientContext &context,
	                                                            const std::string &query);

private:
	DuckDBManager(const DuckDBManager &) = delete;
	DuckDBManager &operator=(const DuckDBManager &) = delete;

	void Initialize();
	void InitializeDatabase();
	// Before the instance is created.
	void ConfigureDatabase(duckdb::DBConfig &config);
	void OnPostInit(duckdb::ClientContext &context);
	// Reloads S3/Azure secrets per GetConnection so a catalog change reaches the
	// next session; OnPostInit runs once per instance and would miss it.
	void RefreshConnectionState(duckdb::ClientContext &context);

	void DropSecrets(duckdb::ClientContext &context);
	void LoadSecrets(duckdb::ClientContext &context);

	// Raw pointer: deleted only when initialization fails, never at process exit.
	duckdb::DuckDB *database;
	duckdb::unique_ptr<duckdb::Connection> connection;

	char *duckdb_temp_directory;
	// Max memory DuckDB can use in MB (e.g., 4096 for 4GB)
	int duckdb_maximum_memory;
	// Max DuckDB threads. -1 leaves DuckDB's default (all cores).
	int duckdb_threads;

	bool secrets_valid_ = false;
	static duckdb::unique_ptr<DuckDBManager> instance_;
};

/* Throws a duckdb exception on error (the DECLARE_PG_FUNCTION guard turns it into a PG error). */
duckdb::unique_ptr<duckdb::QueryResult> DuckDBQueryOrThrow(duckdb::ClientContext &context, const std::string &query);

/* Unwraps the JSON-serialized duckdb ErrorData in e.what() to the plain message. */
std::string DuckDBErrorMessage(const std::exception &e);

/* Inside ereport(): gives the error the SQLSTATE, detail and hint of the DuckDB exception. */
int DuckDBErrorFields(const std::exception &e);

} // namespace pgducklake

/* Backend: attach its DuckLake catalog in the worker again (CREATE EXTENSION, ALTER EXTENSION UPDATE). */
// migrate: upgrade a 1.0-format catalog to format 1.1 while attaching.
void ducklake_attach_catalog(bool migrate = false);

namespace pgducklake {

/* Allow opening a PG subtransaction while the worker holds this transaction's
 * writes (SUBXACT_EVENT_START_SUB guard; e.g. DuckLake FlushChanges retry loop). */
void SetAllowSubtransaction(bool allow);

/* DuckDB catalog that deparsed queries name for DuckLake tables; nullptr restores the default. */
void SetDeparseCatalog(const char *catalog);

} // namespace pgducklake
