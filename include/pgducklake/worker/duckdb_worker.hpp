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
// specs/tla/SessionLifecycle.tla models the handoff and cleanup,
// specs/tla/WorkerPump.tla the main thread's pump and the RPC round trip.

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
	virtual ~RemoteResult() = default;
	// What the worker's prepare reported; blocks until it does. A worker-side
	// failure is rethrown as a duckdb exception of the same type.
	virtual const ResultSchema &Schema() = 0;
	// Next chunk, or nullptr once the result is complete; throws like Schema().
	// The chunk references memory owned by the result: it dies at the next
	// Fetch or when the result is destroyed.
	virtual duckdb::unique_ptr<duckdb::DataChunk> Fetch() = 0;
	// True once the worker reported that the query itself failed, as opposed to
	// the dispatch (cancel, worker exit).
	virtual bool QueryFailed() const = 0;
};

class DuckdbWorker {
public:
	struct Settings {
		const char *name;          // shared memory segment name and bgw_type
		const char *library_name;  // bgw_library_name
		const char *function_name; // bgw_function_name; that function calls Main()
		int *max_sessions;         // worker capacity, read each time a session is admitted
		// Page arena, read when the worker starts: page size in kB, total pages,
		// and pages reserved for each admitted session (the rest is a shared
		// overflow). Admission also waits for the reserved pages.
		int *page_size_kb;
		int *arena_pages;
		int *reserved_pages;
	};

	explicit DuckdbWorker(Settings settings);
	virtual ~DuckdbWorker() = default;

	// _PG_init: shared memory hooks and backend cleanup callbacks.
	void Init();

	// Backend: ship a query to this database's worker, spawning it if needed.
	// Returns once the query is posted; waiting happens in RemoteResult.
	duckdb::unique_ptr<RemoteResult> Dispatch(QueryFrame frame);

	// Worker process body; the extension's bgworker entry point calls it.
	void Main(Oid database_oid);

	struct Stats {
		int pid;
		int active_sessions;
		uint64_t total_sessions;
		int arena_pages;
		int free_arena_pages;
		uint64_t page_requests; // requests that lent pages to a backend
		uint64_t lent_pages;    // pages lent with them
	};
	// Registry entry for the current database; false while no worker is registered.
	bool GetStats(Stats &stats);
	// Workers of the cluster that run or start, the calling one included.
	int WorkerCount();

protected:
	// Worker main thread, once at startup, inside a transaction: create and
	// configure the engine.
	virtual duckdb::DuckDB &Prime() = 0;
	// Worker main thread, outside any transaction, before a session is admitted.
	virtual void
	BeforeSession() {
	}
	// Worker session thread: apply the shipped settings to the session's connection.
	virtual void ConfigureSession(duckdb::Connection &con, const QueryFrame &frame);
	// Worker session thread: each statement of the frame before it runs; may change it or throw to refuse it.
	virtual void
	VetStatement(duckdb::Connection &, const QueryFrame &, duckdb::SQLStatement &) {
	}
	// Worker session thread: an error message, or result text of a frame with rewrite_output, before it is sent.
	virtual void
	RewriteText(const QueryFrame &, std::string &) {
	}
	// Backend, inside the dispatching statement: answer an RPC from the worker.
	// `dispatch` identifies the dispatched query within this backend. Rows of
	// the answer go into `pages` (empty if the worker lent none), each written
	// with a PageWriter, in order; `pages_used` says how many were written. The
	// returned reply is control data only.
	virtual std::string ServeRequest(uint64_t dispatch, const std::string &request, const std::vector<char *> &pages,
	                                 size_t page_size, uint32_t &pages_used) = 0;
	// Backend: a dispatched query ended, so what was kept to answer its requests
	// can go. `in_statement` is false when the dispatch was dropped instead
	// (cancel, end of its transaction, exit); PostgreSQL must not be called then.
	virtual void
	DispatchEnded(uint64_t /*dispatch*/, bool /*in_statement*/) {
	}

private:
	friend struct WorkerInternals;
	Settings settings_;
};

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
	friend struct WorkerInternals;
	SessionPage(uint64_t session, uint32_t page, char *data, size_t size, bool reserved, bool in_place);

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

} // namespace pgducklake
