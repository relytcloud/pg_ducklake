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
	void RewriteText(const pgddb::QueryFrame &frame, std::string &message) override;
	std::string ServeRequest(const std::string &request) override;

private:
	DuckLakeWorker();
};

// Worker session: rows its backend shipped, scannable in the worker's engine
// as TableExpression() for as long as this object lives.
class BackendRows {
public:
	// Takes the rows of a successful, detached result.
	explicit BackendRows(duckdb::QueryResult &result);
	~BackendRows();
	BackendRows(const BackendRows &) = delete;
	BackendRows &operator=(const BackendRows &) = delete;

	std::string TableExpression() const;

private:
	uint64_t token_;
};

// The DuckLake attach `context` works on: its backend's inside a worker session.
std::string SessionCatalogName(duckdb::ClientContext &context);

// Backend: the worker holds a DuckDB transaction with this transaction's DuckLake writes.
bool WorkerTransactionOpen();
// Backend: answering a request of the worker, which runs this backend's statement meanwhile.
bool ServingWorkerRequest();
void CommitWorkerTransaction();

// Backend: a DuckDB statement issued by the extension itself (DDL, CALL) goes to the worker.
bool RunsInWorker();
// `sql` names the DuckLake as PGDUCKLAKE_DUCKDB_CATALOG; the result is materialized.
duckdb::unique_ptr<duckdb::QueryResult> QueryInWorker(const std::string &sql);

// Backend: its own engine ran, so the worker's attach for this backend may hold stale catalog options.
void InvalidateWorkerCatalog();

// _PG_init: construct the singleton, register its hooks and install the dispatch gate.
void InitDuckdbWorker();

} // namespace pgducklake
