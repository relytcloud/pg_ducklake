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
	std::string ServeRequest(uint64_t dispatch, const std::string &request) override;
	void DispatchEnded(uint64_t dispatch, bool in_statement) override;

private:
	DuckLakeWorker();
};

// Worker session: the rows of a metadata SELECT that its backend runs, scannable
// in the worker's engine as TableExpression() for as long as this object lives.
// A scan reads them batch by batch.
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

// Worker: the session running the current query of the backend that `catalog` serves, if any.
duckdb::shared_ptr<duckdb::ClientContext> BackendSessionContext(const std::string &catalog);

// The DuckLake attach a query on `context` works on: in the worker, the one of the session's backend.
std::string SessionCatalogName(duckdb::ClientContext &context);

// Backend: the worker holds a DuckDB transaction with this transaction's DuckLake writes.
bool WorkerTransactionOpen();
// Backend: answering a request of the worker, which runs this backend's statement meanwhile.
bool ServingWorkerRequest();
void CommitWorkerTransaction();
void RollbackWorkerTransaction();

// Backend: a DuckDB statement issued by the extension itself (DDL, CALL) goes to the worker.
bool RunsInWorker();
// `sql` names the DuckLake as PGDUCKLAKE_DUCKDB_CATALOG; the result is materialized.
// `user_sql`: text a user wrote (ducklake.raw_query), kept from changing what backends share.
// `force_transaction` opens the worker transaction outside a transaction block too.
duckdb::unique_ptr<duckdb::QueryResult> QueryInWorker(const std::string &sql, bool user_sql = false,
                                                      bool force_transaction = false);

// Backend: attach this backend's DuckLake in the worker again, once with these extra ATTACH options.
void ReattachWorkerCatalog(const std::string &attach_options);

// Backend: start over with a fresh connection and DuckLake attach in the worker.
void ResetWorkerSession();

// Backend: its own engine ran, so the worker's attach for this backend may hold stale catalog options.
void InvalidateWorkerCatalog();

// Why `value` cannot be ducklake.worker_duckdb_settings, as far as that shows without an engine; empty if it can.
std::string CheckWorkerDuckdbSettings(const char *value);

// _PG_init: construct the singleton, register its hooks and install the dispatch gate.
void InitDuckdbWorker();

} // namespace pgducklake
