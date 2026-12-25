#pragma once

#include "pgddb/pg/declarations.hpp"

#include <common/ducklake_encryption.hpp>
#include <common/ducklake_options.hpp>
#include <common/ducklake_snapshot.hpp>
#include <duckdb/common/shared_ptr.hpp>
#include <duckdb/common/unique_ptr.hpp>
#include <metadata_manager/ducklake_metadata_manager_v1_1.hpp>
#include <metadata_manager/postgres_native_metadata_manager.hpp>
#include <storage/ducklake_metadata_info.hpp>
#include <storage/ducklake_metadata_manager.hpp>
#include <storage/ducklake_transaction.hpp>

namespace pgducklake {

/* Worker RPC request: one kind byte followed by the placeholder-substituted SQL. */
constexpr char WORKER_REQUEST_QUERY = 'Q';       // Query()/Execute(): materialized or error result
constexpr char WORKER_REQUEST_COMMIT = 'C';      // ExecuteCommit(): empty or error result
constexpr char WORKER_REQUEST_TABLE = 'T';       // SELECT over PostgreSQL relations: opens a cursor, first batch
constexpr char WORKER_REQUEST_ROWS = 'R';        // like TABLE, with the snapshot and search_path of QUERY
constexpr char WORKER_REQUEST_FETCH = 'F';       // cursor id: its next batch
constexpr char WORKER_REQUEST_DESCRIBE = 'D';    // columns and row estimate of a PostgreSQL relation
constexpr char WORKER_REQUEST_INDEX_ORDER = 'O'; // whether an index of a PostgreSQL relation yields an order

/* In-process SPI primitives behind Query()/Execute() and ExecuteCommit(); the
 * duckdb worker's RPC service runs them on the dispatching backend. The SQL
 * must be fully placeholder-substituted. */
duckdb::unique_ptr<duckdb::QueryResult> ExecuteMetadataQueryLocally(const duckdb::string &sql);
/*
 * The next batch of a cursor: at most ducklake.worker_scan_batch_size of rows, but always one row. `cursor` 0
 * opens one over `sql` for `owner`; it comes back 0 once the cursor is exhausted or failed, which closes it.
 * `table_read`: read PostgreSQL relations as the current user, under the active snapshot and the caller's
 * search_path; otherwise like ExecuteMetadataQueryLocally. A cursor keeps the snapshot it was opened with and
 * is closed with its (sub)transaction at the latest.
 */
duckdb::unique_ptr<duckdb::QueryResult> FetchCursorLocally(uint64_t &cursor, const duckdb::string &sql, bool table_read,
                                                           uint64_t owner);
/* Does not call PostgreSQL. */
bool HasCursorsLocally(uint64_t owner);
void CloseCursorsLocally(uint64_t owner);
/* Throws duckdb::TransactionException on failure, like ExecuteCommit(). */
duckdb::unique_ptr<duckdb::QueryResult> ExecuteMetadataCommitLocally(const duckdb::string &sql);

class PgDuckLakeMetadataManager : public duckdb::PostgresNativeMetadataManager {
public:
	explicit PgDuckLakeMetadataManager(duckdb::DuckLakeTransaction &transaction, bool v1_1 = false);
	~PgDuckLakeMetadataManager() override;

	static duckdb::unique_ptr<duckdb::DuckLakeMetadataManager>
	Create(duckdb::DuckLakeTransaction &transaction) {
		return duckdb::make_uniq<PgDuckLakeMetadataManager>(transaction);
	}

	duckdb::unique_ptr<duckdb::QueryResult> Execute(duckdb::string &query) override;
	duckdb::unique_ptr<duckdb::QueryResult> Execute(duckdb::DuckLakeSnapshot snapshot, duckdb::string &query) override;
	duckdb::unique_ptr<duckdb::QueryResult> ExecuteCommit(duckdb::DuckLakeSnapshot snapshot,
	                                                      duckdb::string &query) override;
	duckdb::unique_ptr<duckdb::QueryResult> ExecuteInTransaction(duckdb::string &query) override;

	duckdb::unique_ptr<duckdb::QueryResult> Query(duckdb::string &query) override;
	duckdb::unique_ptr<duckdb::QueryResult> Query(duckdb::DuckLakeSnapshot snapshot, duckdb::string &query) override;

	// Inlined-data reads are DuckDB-dialect SQL; run them in DuckDB over the PG heap scan.
	duckdb::unique_ptr<duckdb::QueryResult> QueryInlinedData(duckdb::DuckLakeSnapshot snapshot,
	                                                         duckdb::string query) override;

	// DuckLake swaps managers per catalog format version; keep the SPI one.
	duckdb::unique_ptr<duckdb::DuckLakeMetadataManager> CreateForVersion(duckdb::DuckLakeVersion version) override;
	duckdb::string GetSchemaTableStatement() override;
	duckdb::string GetDataFileTableStatement() override;
	duckdb::string GetDeleteFileTableStatement() override;
	duckdb::string GetFileColumnStatsTableStatement() override;
	duckdb::string GetTableColumnStatsTableStatement() override;
	duckdb::string GetCreateTableStatements() override;
	duckdb::string GetVersionString() override;

	static bool IsInitialized();
	// In-process SPI backend has no DuckDB metadata connection: the base AttachMetadata
	// ATTACHes on it (null here) and MetadataExists probes ducklake_metadata in a way that
	// would abort the PG transaction if absent. Override both seams.
	duckdb::unique_ptr<duckdb::QueryResult> AttachMetadata(const duckdb::string &attach_query) override;
	bool MetadataExists() override;
	void InitializeDuckLake(bool has_explicit_schema, duckdb::DuckLakeEncryption encryption) override;

private:
	static void EnsureSnapshotTrigger();
	// Worker session thread: the dispatched connection whose backend answers
	// metadata RPCs; null in-process and on the worker main thread.
	duckdb::shared_ptr<duckdb::ClientContext> WorkerSessionContext();
	duckdb::unique_ptr<duckdb::QueryResult> RunMetadataQuery(const duckdb::string &query);
	duckdb::unique_ptr<duckdb::QueryResult>
	QueryInlinedDataInWorker(duckdb::ClientContext &session, duckdb::DuckLakeSnapshot snapshot, duckdb::string query);
	// Source of the v1.1 metadata DDL; null for a v1.0 catalog.
	duckdb::unique_ptr<duckdb::DuckLakeMetadataManagerV1_1<duckdb::PostgresMetadataManager>> v1_1_statements;

protected:
	duckdb::Identifier GetInlinedTableQueries(duckdb::DuckLakeSnapshot commit_snapshot,
	                                          const duckdb::DuckLakeTableInfo &table,
	                                          duckdb::vector<duckdb::string> &inlined_tables,
	                                          duckdb::string &inlined_table_queries) override;
};

/* Direct-insert planner-time state. GetTableInliningInfo() returns true only for
 * TI_OK; callers needing the reason use GetTableInliningState() directly. */
enum TableInliningState {
	TI_OK = 0,
	TI_NO_TABLE,                /* table not found in ducklake metadata */
	TI_NO_INLINED_TABLE,        /* data_inlining_row_limit not set / <= 0 */
	TI_SCHEMA_VERSION_MISMATCH, /* inlined schema_version != max schema_version */
};

/* Also returns data_inlining_row_limit when state == TI_OK; row_limit_out may
 * be NULL. */
TableInliningState GetTableInliningState(Oid table_oid, uint64_t *table_id_out, uint64_t *schema_version_out,
                                         int64_t *row_limit_out);

bool GetTableInliningInfo(Oid table_oid, uint64_t *table_id_out, uint64_t *schema_version_out);

} // namespace pgducklake
