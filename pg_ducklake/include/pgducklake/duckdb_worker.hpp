#pragma once
// pg_ducklake's shared per-database DuckDB worker (see pgddb/worker/duckdb_worker.hpp).

#include "pgddb/worker/duckdb_worker.hpp"

#include <string>

namespace pgducklake {

class DuckLakeWorker final : public pgddb::DuckdbWorker {
public:
	static DuckLakeWorker &Get();

protected:
	duckdb::DuckDB &Prime() override;
	void BeforeSession() override;
	void ConfigureSession(duckdb::Connection &con, const pgddb::QueryFrame &frame) override;
	void VetStatement(duckdb::Connection &con, const pgddb::QueryFrame &frame,
	                  duckdb::SQLStatement &statement) override;
	void RewriteText(const pgddb::QueryFrame &frame, std::string &message) override;
	std::string ServeRequest(uint64_t dispatch, const std::string &request, const std::vector<char *> &pages,
	                         size_t page_size, uint32_t &pages_used) override;
	void DispatchEnded(uint64_t dispatch, bool in_statement) override;

private:
	DuckLakeWorker();
};

// Worker session: the rows of a metadata SELECT that its backend runs, scannable
// in the worker's engine as TableExpression() for as long as this object lives.
// A scan reads them page by page.
class BackendRows {
public:
	// Throws if the backend cannot run `sql`.
	BackendRows(duckdb::ClientContext &session, const std::string &sql);
	~BackendRows();
	BackendRows(const BackendRows &) = delete;
	BackendRows &operator=(const BackendRows &) = delete;

	std::string TableExpression() const;

private:
	uint64_t token_;
};

// Worker session: the materialized result of metadata SQL that its backend runs. A failure of the SQL is the
// result's error; losing the backend throws.
duckdb::unique_ptr<duckdb::QueryResult> BackendQueryResult(duckdb::ClientContext &session, const std::string &sql);

// Worker: the dispatched connection whose backend answers the requests of `context`: itself, or the one
// `context` was opened for; null if that runs no query now.
duckdb::shared_ptr<duckdb::ClientContext> WorkerSessionContext(duckdb::ClientContext &context);

// Worker: the DuckLake attach a query on `context` works on, the one of its backend.
std::string SessionCatalogName(duckdb::ClientContext &context);

// Worker: the FILE_ACCESS_* (see file_access.hpp) of the role whose statement `context` runs or serves.
uint32_t SessionFileAccess(duckdb::ClientContext &context);

// Backend: the worker holds a DuckDB transaction with this transaction's DuckLake writes.
bool WorkerTransactionOpen();
// Backend: answering a request of the worker, which runs this backend's statement meanwhile.
bool ServingWorkerRequest();
void CommitWorkerTransaction();
void RollbackWorkerTransaction();

// Backend: run a DuckDB statement of the extension itself (DDL, CALL) in the worker; throws on error.
// `sql` names the DuckLake as PGDUCKLAKE_DUCKDB_CATALOG; the result is materialized.
// `user_sql`: text a user wrote (ducklake.raw_query), kept from changing what backends share.
// `force_transaction` opens the worker transaction outside a transaction block too.
// `rename_catalog`: false for `sql` that names the DuckLake as BackendCatalogName() because it contains user
// values, in which PGDUCKLAKE_DUCKDB_CATALOG must not be replaced.
duckdb::unique_ptr<duckdb::QueryResult> QueryInWorker(const std::string &sql, bool user_sql = false,
                                                      bool force_transaction = false, bool rename_catalog = true);

// Backend: the name of its DuckLake attach in the worker.
const char *BackendCatalogName();

// Backend: run a query the planner routed to DuckDB in the worker, for the planner (describe_only) or the
// CustomScan node. `sql_prefix` is prepended to the deparsed query (the node's EXPLAIN prefix).
duckdb::unique_ptr<pgddb::RemoteResult> DispatchToWorker(const Query *query, ParamListInfo params,
                                                         const char *sql_prefix, bool describe_only);

// Backend: attach this backend's DuckLake in the worker again, once with these extra ATTACH options.
void ReattachWorkerCatalog(const std::string &attach_options);

// Backend: start over with a fresh connection and DuckLake attach in the worker.
void ResetWorkerSession();

// Why `value` cannot be ducklake.worker_duckdb_settings, as far as that shows without an engine; empty if it can.
std::string CheckWorkerDuckdbSettings(const char *value);

// _PG_init: construct the singleton and register its hooks.
void InitDuckdbWorker();

} // namespace pgducklake
