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
	void RewriteErrorMessage(const pgddb::QueryFrame &frame, std::string &message) override;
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

// _PG_init: construct the singleton, register its hooks and install the dispatch gate.
void InitDuckdbWorker();

} // namespace pgducklake
