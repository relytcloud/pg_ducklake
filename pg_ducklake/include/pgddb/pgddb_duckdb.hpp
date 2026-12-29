#pragma once

#include "duckdb.hpp"

namespace pgddb {

class DuckDBManager {
public:
	DuckDBManager()
	    : database(nullptr), connection(nullptr), duckdb_temp_directory(strdup("")), duckdb_maximum_memory(0),
	      duckdb_threads(1) {
	}
	virtual ~DuckDBManager() = default;

	inline duckdb::DuckDB &
	GetDatabase() {
		return *database;
	}

	duckdb::Connection *GetConnection();

private:
	DuckDBManager(const DuckDBManager &) = delete;
	DuckDBManager &operator=(const DuckDBManager &) = delete;
	void InitializeDatabase();

protected:
	void Initialize();
	// Before the instance is created.
	virtual void
	ConfigureDatabase(duckdb::DBConfig & /*config*/) {
	}
	virtual void
	OnPostInit(duckdb::ClientContext & /*context*/) {
	}
	virtual void
	RefreshConnectionState(duckdb::ClientContext & /*context*/) {
	}

	// Raw pointer: deleted only when initialization fails, never at process exit.
	duckdb::DuckDB *database;
	duckdb::unique_ptr<duckdb::Connection> connection;

	char *duckdb_temp_directory;
	// Max memory DuckDB can use in MB (e.g., 4096 for 4GB)
	int duckdb_maximum_memory;
	// Max DuckDB threads. -1 leaves DuckDB's default (all cores).
	int duckdb_threads;

public:
	static duckdb::unique_ptr<duckdb::QueryResult> QueryOrThrow(duckdb::ClientContext &context,
	                                                            const std::string &query);
};

} // namespace pgddb
