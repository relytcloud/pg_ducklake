#pragma once

#include "duckdb.hpp"

namespace pgddb {

class DuckDBManager {
public:
	DuckDBManager()
	    : database(nullptr), connection(nullptr), duckdb_temp_directory(strdup("")),
	      duckdb_extension_directory(strdup("")), duckdb_max_temp_directory_size(strdup("")), duckdb_maximum_memory(0),
	      duckdb_threads(1) {
	}
	virtual ~DuckDBManager() = default;

	inline duckdb::DuckDB &
	GetDatabase() {
		return *database;
	}

	duckdb::Connection *GetConnection(bool force_transaction = false);

private:
	DuckDBManager(const DuckDBManager &) = delete;
	DuckDBManager &operator=(const DuckDBManager &) = delete;
	void InitializeDatabase();

protected:
	void Initialize();
	virtual void
	OnPostInit(duckdb::ClientContext & /*context*/) {
	}
	virtual void
	RefreshConnectionState(duckdb::ClientContext & /*context*/) {
	}

	// Whether GetConnection should open a DuckDB transaction.
	virtual bool ShouldBeginTransaction();

	/*
	 * FIXME: raw pointer, not unique_ptr: the MotherDuck extension ABORTs when
	 * the DuckDB database destructor runs at process exit, crashing Postgres.
	 */
	duckdb::DuckDB *database;
	duckdb::unique_ptr<duckdb::Connection> connection;

	char *duckdb_temp_directory;
	char *duckdb_extension_directory;
	// Max data in DuckDB's temp_directory when set (e.g., 1GB)
	char *duckdb_max_temp_directory_size;
	// Max memory DuckDB can use in MB (e.g., 4096 for 4GB)
	int duckdb_maximum_memory;
	// Max DuckDB threads. -1 leaves DuckDB's default (all cores).
	int duckdb_threads;

public:
	static duckdb::unique_ptr<duckdb::QueryResult> QueryOrThrow(duckdb::ClientContext &context,
	                                                            const std::string &query);
};

} // namespace pgddb
