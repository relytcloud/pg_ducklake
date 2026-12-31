#pragma once
// Shared per-database DuckDB worker.
//
// One background worker per database hosts one DuckDB instance and prepares
// and executes the queries that backends dispatch to it, one session thread
// per query, so a backend never creates a DuckDB instance of its own. A
// backend's queries run on one connection the worker keeps for
// it, so session-local DuckDB state (SET, variables, temporary objects) stays
// with that backend; a query dispatched while the backend still reads another
// result gets a connection of its own without that state. In short: the planner asks the worker for the result schema,
// the CustomScan node for the rows. Only the worker's main thread touches PostgreSQL (registry, dsm, shm_mq, latch);
// session threads and DuckDB scheduler threads reach it through in-process
// queues, and anything the query needs from PostgreSQL (DuckLake metadata SQL,
// PostgreSQL table scans) is an RPC back to the dispatching backend, executed
// there inside that backend's own transaction and snapshot.
//
// The rings of a dispatch are its control plane and the worker's page arena
// is the data plane: no row travels on a ring. The worker writes result rows
// into arena pages and the backend reads them in place; for rows the worker
// needs from the backend it lends pages with the RPC, the backend writes the
// rows into as many of them as it has rows for and the worker reads them in
// place. Only the worker takes and accounts pages, so a backend never waits
// for the arena.
//
// A dispatch creates a small dsm segment (header + two shm_mq rings; a frame
// larger than a ring is streamed through it), posts its
// handle on the worker registry's mailbox and waits for frames. The worker
// drains the mailbox while it has capacity, attaches, validates the nonce in
// the header and spawns the session thread. Segments live while a process is
// attached: backend abort and worker exit detach, nothing else is refcounted.
// src/worker/specs/SessionLifecycle.tla models the handoff and cleanup,
// src/worker/specs/WorkerPump.tla the main thread's pump and the RPC round trip.

#include "duckdb.hpp"

#include <string>
#include <utility>
#include <vector>

#include "pgducklake/pg/declarations.hpp"
#include "pgducklake/worker/worker_protocol.hpp"

#include "pgducklake/pg/cpp_only_file.hpp" // Must be last include.

namespace pgducklake {

// Backend-side handle on a dispatched query. Destroying it releases the session.
class RemoteResult {
public:
	~RemoteResult();
	RemoteResult(const RemoteResult &) = delete;
	RemoteResult &operator=(const RemoteResult &) = delete;

	// What the worker's prepare reported; blocks until it does. A worker-side
	// failure is rethrown as a duckdb exception of the same type.
	const ResultSchema &Schema();
	// Next chunk, or nullptr once the result is complete; throws like Schema().
	// The chunk references memory owned by the result: it dies at the next
	// Fetch or when the result is destroyed.
	duckdb::unique_ptr<duckdb::DataChunk> Fetch();
	// True once the worker reported that the query itself failed, as opposed to
	// the dispatch (cancel, worker exit).
	bool
	QueryFailed() const {
		return query_failed_;
	}

private:
	friend duckdb::unique_ptr<RemoteResult> DispatchQuery(QueryFrame frame);
	friend void ReleaseDispatchedQueries();
	friend void EndSubTransactionDispatches(bool committed, SubTransactionId subid, SubTransactionId parent_subid);

	RemoteResult();
	void Open(QueryFrame &frame);
	void Release();
	void EnsureWorker();
	void Post();
	void Send(const std::string &frame);
	void WaitForWorker();
	// Raises a pending cancel or termination as a C++ exception, after detaching.
	void CheckInterrupts();
	bool WorkerAttached();
	// Receives one frame; returns a chunk, or nullptr for SCHEMA/RPC/DONE.
	duckdb::unique_ptr<duckdb::DataChunk> ReceiveOne(bool &received);
	// Reports the page of the chunk just consumed; must run before any wait.
	void FreeHeldPage();
	void FreePage(uint32_t page);
	char *PageAddress(uint32_t page);
	// Calls DispatchEnded, once: no more requests of this dispatch follow.
	void End(bool in_statement);

	SubTransactionId subxid_;
	uint64_t id_;
	bool ended_ = false;

	dsm_handle arena_handle_ = 0;
	dsm_segment *arena_seg_ = nullptr;
	char *arena_base_ = nullptr;
	uint32_t arena_page_size_ = 0;
	uint32_t arena_page_count_ = 0;
	uint32_t held_page_ = NO_ARENA_PAGE;
	PageReader reader_;

	Oid dboid_;
	uint32_t worker_gen_ = 0;
	dsm_segment *seg_ = nullptr;
	shm_mq *req_mq_ = nullptr;
	shm_mq *resp_mq_ = nullptr;
	shm_mq_handle *req_ = nullptr;
	shm_mq_handle *resp_ = nullptr;
	bool posted_ = false;
	bool released_ = false;
	bool done_ = false;
	bool have_schema_ = false;
	bool query_failed_ = false;
	ResultSchema schema_;
};

// Backend: ship a query to this database's worker, spawning it if needed.
// Returns once the query is posted; waiting happens in RemoteResult.
duckdb::unique_ptr<RemoteResult> DispatchQuery(QueryFrame frame);

// Backend, end of a transaction or process exit: detach every dispatched query. A query belongs to its
// scan state or planner frame, which may be destroyed later.
void ReleaseDispatchedQueries();
// Backend: the dispatched queries of a subtransaction that ended are detached
// (abort) or become its parent's (commit).
void EndSubTransactionDispatches(bool committed, SubTransactionId subid, SubTransactionId parent_subid);

struct WorkerStats {
	int pid;
	int active_sessions;
	uint64_t total_sessions;
	int arena_pages;
	int free_arena_pages;
	uint64_t page_requests; // requests that lent pages to a backend
	uint64_t lent_pages;    // pages lent with them
};
// Registry entry for the current database; false while no worker is registered.
bool GetWorkerStats(WorkerStats &stats);
// Generation of the DuckLake options of the current database; `bump` after a commit that changed one.
uint64_t OptionsGeneration(bool bump = false);
// Workers of the cluster that run or start, the calling one included.
int WorkerCount();

// The DuckLake side of the worker (ducklake_worker.cpp), called by the
// transport and process side (duckdb_worker.cpp).

// Worker main thread, once at startup, inside a transaction: create and
// configure the engine.
duckdb::DuckDB &PrimeWorkerEngine();
// The worker's table functions, replacement scan, optimizer, connection id
// setting and the built-in functions it overrides.
void RegisterWorkerFunctions(duckdb::ExtensionLoader &loader);
// Worker main thread, outside any transaction, before a session is admitted.
void BeforeWorkerSession();
// Worker session thread: attach the backend's DuckLake and apply the shipped
// settings to the session's connection.
void ConfigureSession(duckdb::Connection &con, const QueryFrame &frame);
// Worker session thread: each statement of the frame before it runs; may change it or throw to refuse it.
void VetStatement(duckdb::Connection &con, const QueryFrame &frame, duckdb::SQLStatement &statement);
// Worker session thread: an error message, or result text of a frame with rewrite_output, before it is sent.
void RewriteText(const QueryFrame &frame, std::string &message);
// Backend, inside the dispatching statement: answer an RPC from the worker.
// `dispatch` identifies the dispatched query within this backend. Rows of
// the answer go into `pages` (empty if the worker lent none), each written
// with a PageWriter, in order; `pages_used` says how many were written. The
// returned reply is control data only.
std::string ServeRequest(uint64_t dispatch, const std::string &request, const std::vector<char *> &pages,
                         size_t page_size, uint32_t &pages_used);
// Backend: a dispatched query ended, so what was kept to answer its requests
// can go. `in_statement` is false when the dispatch was dropped instead
// (cancel, end of its transaction, exit); PostgreSQL must not be called then.
void DispatchEnded(uint64_t dispatch, bool in_statement);

// PG $n parameters as DuckDB values named "n", for a QueryFrame.
std::vector<std::pair<std::string, duckdb::Value>> DispatchParameters(ParamListInfo params);

// True inside a duckdb worker process.
bool InDuckdbWorker();
// Worker: true on the main thread, the only thread that may call PostgreSQL.
bool OnWorkerMainThread();
// Worker: true if `context` is a dispatched session's connection.
bool HasWorkerSession(duckdb::ClientContext &context);
// Worker: an arena page lent for rows that a session's backend writes. It
// goes back to the arena with the last reference to it.
class SessionPage {
public:
	SessionPage(uint64_t session, uint32_t page, char *data, size_t size, bool reserved, bool in_place);
	~SessionPage();
	SessionPage(const SessionPage &) = delete;
	SessionPage &operator=(const SessionPage &) = delete;

	const char *
	Data() const {
		return data_;
	}
	size_t
	Size() const {
		return size_;
	}
	// The vectors read from the page may keep referencing it. Rows of any other
	// page must be copied out and the page released before DuckDB runs on: a
	// reserved page of the session, or an overflow page beyond its quota.
	bool
	InPlace() const {
		return in_place_;
	}
	uint32_t
	Number() const {
		return page_;
	}

private:
	uint64_t session_;
	uint32_t page_;
	char *data_;
	size_t size_;
	bool reserved_;
	bool in_place_;
};

using SessionPages = std::vector<duckdb::shared_ptr<SessionPage>>;

// The most pages one request lends.
constexpr uint32_t MAX_LENT_PAGES = 8;

// Worker, any thread: round-trip a request to the backend that dispatched the
// session owning `context`. With `pages`, the request lends the backend up to
// `want_pages` pages for the rows of its answer and `pages` receives the ones
// it wrote, in order; the others are free again. The request waits for its
// first page only, while the session has neither a reserved page nor an
// overflow page free, and takes the others from free overflow within the
// session's quota, so it may lend fewer than asked. Throws once that backend
// is gone.
std::string WorkerSessionRequest(duckdb::ClientContext &context, const std::string &request, uint32_t want_pages = 0,
                                 SessionPages *pages = nullptr);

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
// result's error; losing the backend throws. `table_read`: run it as the statement's user under the
// statement's snapshot, like a scan of a PostgreSQL table.
duckdb::unique_ptr<duckdb::QueryResult> BackendQueryResult(duckdb::ClientContext &session, const std::string &sql,
                                                           bool table_read = false);

// Worker: the dispatched connection whose backend answers the requests of `context`: itself, or the one
// `context` was opened for; null if that runs no query now.
duckdb::shared_ptr<duckdb::ClientContext> WorkerSessionContext(duckdb::ClientContext &context);

// Worker: the DuckLake attach a query on `context` works on, the one of its backend.
std::string SessionCatalogName(duckdb::ClientContext &context);

// Worker: the FILE_ACCESS_* (see file_access.hpp) of the role whose statement `context` runs or serves.
uint32_t SessionFileAccess(duckdb::ClientContext &context);

// Backend: the worker holds a DuckDB transaction with this transaction's DuckLake writes.
bool WorkerTransactionOpen();
// Backend: while set, a PG subtransaction may start although the worker holds this transaction's writes
// (DuckLake's commit retry loop). Save, set and restore around BeginInternalSubTransaction.
extern bool allow_subtransaction;
// Backend: answering a request of the worker, which runs this backend's statement meanwhile.
bool ServingWorkerRequest();
void CommitWorkerTransaction();
void RollbackWorkerTransaction();

// Backend: run a DuckDB statement of the extension itself (DDL, CALL) in the worker; throws on error.
// `sql` names the DuckLake as PGDUCKLAKE_DUCKDB_CATALOG; the result is materialized.
// `user_sql`: text a user wrote (ducklake.raw_query), kept from changing what backends share.
// `force_transaction` opens the worker transaction outside a transaction block too.
// `table_path` replaces ducklake.default_table_path for this statement.
// `rename_catalog`: false for `sql` that names the DuckLake as BackendCatalogName() because it contains user
// values, in which PGDUCKLAKE_DUCKDB_CATALOG must not be replaced.
duckdb::unique_ptr<duckdb::QueryResult> QueryInWorker(const std::string &sql, bool user_sql = false,
                                                      bool force_transaction = false, const char *table_path = nullptr,
                                                      bool rename_catalog = true);

// Backend: the name of its DuckLake attach in the worker.
const char *BackendCatalogName();

// Backend: run a query the planner routed to DuckDB in the worker, for the planner (describe_only) or the
// CustomScan node. `sql_prefix` is prepended to the deparsed query (the node's EXPLAIN prefix).
duckdb::unique_ptr<RemoteResult> DispatchToWorker(const Query *query, ParamListInfo params, const char *sql_prefix,
                                                  bool describe_only);

// Backend: attach this backend's DuckLake in the worker again, once with these extra ATTACH options.
void ReattachWorkerCatalog(const std::string &attach_options);

// Backend: start over with a fresh connection and DuckLake attach in the worker.
void ResetWorkerSession();
// Backend: the worker replaces this backend's DuckLake attach before its next statement.
void InvalidateWorkerCatalog();

// Why `value` cannot be ducklake.worker_duckdb_settings, as far as that shows without an engine; empty if it can.
std::string CheckWorkerDuckdbSettings(const char *value);

// _PG_init: the backend's transaction callbacks.
void InitDuckdbWorker();

// The worker registry in shared memory. Init runs with AddinShmemInitLock held.
size_t DuckdbWorkerShmemSize();
void DuckdbWorkerShmemInit();

} // namespace pgducklake
