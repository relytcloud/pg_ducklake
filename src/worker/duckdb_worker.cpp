#include "pgducklake/worker/duckdb_worker.hpp"
#include "pgducklake/worker/worker_protocol.hpp"

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <csignal>
#include <cstring>
#include <deque>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <vector>

#include "pgducklake/pg/error_data.hpp"
#include "pgducklake/pg/interrupts.hpp"
#include "pgducklake/types/conversion.hpp"
#include "pgducklake/pg/guards.hpp"
#include "pgducklake/pg/signal_guard.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/main/valid_checker.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/prepared_statement.hpp"
#include "duckdb/main/query_result_stream.hpp"

extern "C" {
#include "postgres.h"

#include "access/xact.h"
#include "miscadmin.h"
#include "nodes/params.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "port/atomics.h"
#include "postmaster/interrupt.h"
#include "storage/dsm.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "storage/procarray.h"
#include "storage/shm_mq.h"
#include "storage/shmem.h"
#include "storage/spin.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#if PG_VERSION_NUM >= 180000
#include "storage/waiteventset.h"
#endif
}

namespace pgducklake {

// Lets the file-local worker and backend code reach the extension's virtuals.
struct WorkerInternals {
	static const DuckdbWorker::Settings &
	SettingsOf(DuckdbWorker &w) {
		return w.settings_;
	}
	static duckdb::DuckDB &
	Prime(DuckdbWorker &w) {
		return w.Prime();
	}
	static void
	BeforeSession(DuckdbWorker &w) {
		w.BeforeSession();
	}
	static void
	ConfigureSession(DuckdbWorker &w, duckdb::Connection &con, const QueryFrame &frame) {
		w.ConfigureSession(con, frame);
	}
	static void
	VetStatement(DuckdbWorker &w, duckdb::Connection &con, const QueryFrame &frame, duckdb::SQLStatement &statement) {
		w.VetStatement(con, frame, statement);
	}
	static void
	RewriteText(DuckdbWorker &w, const QueryFrame &frame, std::string &message) {
		w.RewriteText(frame, message);
	}
	static std::string
	ServeRequest(DuckdbWorker &w, uint64_t dispatch, const std::string &request, const std::vector<char *> &pages,
	             size_t page_size, uint32_t &pages_used) {
		return w.ServeRequest(dispatch, request, pages, page_size, pages_used);
	}
	static duckdb::shared_ptr<SessionPage>
	MakeSessionPage(uint64_t session, uint32_t page, char *data, size_t size, bool reserved, bool in_place) {
		return duckdb::shared_ptr<SessionPage>(new SessionPage(session, page, data, size, reserved, in_place));
	}
	static void
	DispatchEnded(DuckdbWorker &w, uint64_t dispatch, bool in_statement) {
		w.DispatchEnded(dispatch, in_statement);
	}
};

namespace {

constexpr int MAX_WORKERS = 16;  // databases with a live worker
constexpr int MAILBOX_CAP = 256; // posted sessions a worker has not admitted yet
// The rings carry control frames only and a segment is created per dispatch,
// so they are sized for the usual query text, schema or request; shm_mq
// streams a larger frame through the ring while the other side reads.
constexpr Size RING_BYTES = 16 * 1024;
constexpr size_t OUTBOX_LIMIT = 64 * 1024; // frame bytes a session thread may queue behind
constexpr int SPAWN_TIMEOUT_MS = 60 * 1000;

enum WorkerState : int { WORKER_EMPTY = 0, WORKER_STARTING, WORKER_RUNNING };

struct MailboxEntry {
	dsm_handle handle;
	uint64 nonce;
};

struct WorkerEntry {
	Oid dboid;
	int state;
	uint32 generation; // bumped each time a worker reaches WORKER_RUNNING
	pid_t pid;
	pid_t starter_pid; // backend that claimed the entry while WORKER_STARTING
	uint32 claim;      // identifies the spawn this claim belongs to
	Latch *latch;
	dsm_handle arena_handle; // the worker's page arena
	pg_atomic_uint32 arena_pages;
	pg_atomic_uint32 arena_free_pages; // written by any worker thread
	pg_atomic_uint64 page_requests;    // requests that lent pages; same
	pg_atomic_uint64 lent_pages;       // pages lent with them; same
	int active_sessions;
	uint64 total_sessions;
	uint32 mailbox_head;
	uint32 mailbox_count;
	MailboxEntry mailbox[MAILBOX_CAP];
	char start_error[512]; // why the worker claimed for this entry could not start
	char start_sqlstate[6];
};

struct WorkerShmem {
	slock_t lock;
	uint64 next_nonce;
	uint32 next_claim;
	WorkerEntry entries[MAX_WORKERS];
};

// dsm segment: header, then the two shm_mq rings.
struct SessionHeader {
	uint64 nonce;
	int backend_pid;
};

constexpr Size REQUEST_OFFSET = MAXALIGN(sizeof(SessionHeader));
constexpr Size REQUEST_RING = RING_BYTES - REQUEST_OFFSET;
constexpr Size RESPONSE_OFFSET = RING_BYTES;
constexpr Size RESPONSE_RING = RING_BYTES;
constexpr Size SEGMENT_SIZE = 2 * RING_BYTES;

// Page arena: one dsm segment per worker, shared by all its sessions. The
// worker owns the page accounting: it takes every page, for its own results
// and for the rows it asks a backend to write, so a backend never waits for
// the arena.
struct ArenaHeader {
	uint32 page_size;
	uint32 page_count;
};

constexpr Size ARENA_PAGES_OFFSET = 64;
constexpr uint32 NO_PAGE = NO_ARENA_PAGE;

WorkerShmem *g_shmem = nullptr;
DuckdbWorker *g_worker = nullptr;
#if PG_VERSION_NUM >= 150000
shmem_request_hook_type prev_shmem_request_hook = nullptr;
#endif
shmem_startup_hook_type prev_shmem_startup_hook = nullptr;

bool g_in_worker = false;
std::thread::id g_main_thread;

// Caller holds g_shmem->lock.
WorkerEntry *
FindEntry(Oid dboid) {
	for (auto &entry : g_shmem->entries) {
		if (entry.state != WORKER_EMPTY && entry.dboid == dboid) {
			return &entry;
		}
	}
	return nullptr;
}

shm_mq_result
SendNowait(shm_mq_handle *mqh, const std::string &frame) {
#if PG_VERSION_NUM >= 150000
	return shm_mq_send(mqh, frame.size(), frame.data(), true, true);
#else
	return shm_mq_send(mqh, frame.size(), frame.data(), true);
#endif
}

void
ShmemRequest() {
#if PG_VERSION_NUM >= 150000
	if (prev_shmem_request_hook) {
		prev_shmem_request_hook();
	}
#endif
	RequestAddinShmemSpace(sizeof(WorkerShmem));
}

void
ShmemStartup() {
	if (prev_shmem_startup_hook) {
		prev_shmem_startup_hook();
	}
	bool found;
	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);
	g_shmem = (WorkerShmem *)ShmemInitStruct(WorkerInternals::SettingsOf(*g_worker).name, sizeof(WorkerShmem), &found);
	if (!found) {
		MemSet(g_shmem, 0, sizeof(WorkerShmem));
		SpinLockInit(&g_shmem->lock);
	}
	LWLockRelease(AddinShmemInitLock);
}

} // namespace

/* ------------------------------------------------------------------------
 * Backend side
 * ------------------------------------------------------------------------ */

class BackendSession final : public RemoteResult {
public:
	explicit BackendSession(DuckdbWorker &worker);
	~BackendSession() override;

	void Open(QueryFrame &frame);
	const ResultSchema &Schema() override;
	bool
	QueryFailed() const override {
		return query_failed_;
	}
	duckdb::unique_ptr<duckdb::DataChunk> Fetch() override;

	void Release();
	SubTransactionId subxid;

private:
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
	void FreePage(uint32 page);
	char *PageAddress(uint32 page);
	// Tells the extension, once, that no more requests of this dispatch follow.
	void End(bool in_statement);

	uint64_t id_;
	bool ended_ = false;

	dsm_handle arena_handle_ = 0;
	dsm_segment *arena_seg_ = nullptr;
	char *arena_base_ = nullptr;
	uint32 arena_page_size_ = 0;
	uint32 arena_page_count_ = 0;
	uint32 held_page_ = NO_PAGE;
	PageReader reader_;

	DuckdbWorker &worker_;
	Oid dboid_;
	uint32 worker_gen_ = 0;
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

namespace {

std::vector<BackendSession *> g_backend_sessions;
bool g_backend_exit_hook = false;
uint64_t g_next_dispatch = 0;

// Arena mappings are shared by this backend's sessions: dsm_attach refuses to
// map a handle twice, and dispatches nest (a function called from a
// dispatched statement dispatches its own queries).
struct ArenaMapping {
	dsm_segment *seg;
	int refs;
};
std::unordered_map<dsm_handle, ArenaMapping> g_arena_mappings;

dsm_segment *
AttachArena(dsm_handle handle) {
	auto it = g_arena_mappings.find(handle);
	if (it != g_arena_mappings.end()) {
		it->second.refs++;
		return it->second.seg;
	}
	dsm_segment *seg = dsm_attach(handle);
	if (!seg) {
		return nullptr;
	}
	dsm_pin_mapping(seg);
	g_arena_mappings[handle] = {seg, 1};
	return seg;
}

void
DetachArena(dsm_handle handle) {
	auto it = g_arena_mappings.find(handle);
	if (it == g_arena_mappings.end()) {
		return;
	}
	if (--it->second.refs == 0) {
		dsm_detach(it->second.seg);
		g_arena_mappings.erase(it);
	}
}

// Transaction end and process exit only detach: a session belongs to its
// scan state or planner frame, which may be destroyed later.
void
ReleaseAllSessions() {
	for (auto *s : g_backend_sessions) {
		s->Release();
	}
}

void
BackendXactCallback(XactEvent event, void *) {
	switch (event) {
	case XACT_EVENT_ABORT:
	case XACT_EVENT_PARALLEL_ABORT:
	case XACT_EVENT_COMMIT:
	case XACT_EVENT_PARALLEL_COMMIT:
		ReleaseAllSessions();
		break;
	default:
		break;
	}
}

void
BackendSubXactCallback(SubXactEvent event, SubTransactionId my_subid, SubTransactionId parent_subid, void *) {
	if (event == SUBXACT_EVENT_ABORT_SUB) {
		for (auto *s : g_backend_sessions) {
			if (s->subxid == my_subid) {
				s->Release();
			}
		}
	} else if (event == SUBXACT_EVENT_COMMIT_SUB) {
		for (auto *s : g_backend_sessions) {
			if (s->subxid == my_subid) {
				s->subxid = parent_subid;
			}
		}
	}
}

void
BackendExitCallback(int, Datum) {
	ReleaseAllSessions();
}

} // namespace

BackendSession::BackendSession(DuckdbWorker &worker)
    : subxid(GetCurrentSubTransactionId()), id_(++g_next_dispatch), worker_(worker), dboid_(MyDatabaseId) {
	if (!g_backend_exit_hook) {
		before_shmem_exit(BackendExitCallback, 0);
		g_backend_exit_hook = true;
	}
	g_backend_sessions.push_back(this);
}

BackendSession::~BackendSession() {
	Release();
	for (auto it = g_backend_sessions.begin(); it != g_backend_sessions.end(); ++it) {
		if (*it == this) {
			g_backend_sessions.erase(it);
			break;
		}
	}
}

// Detaches both rings and the segment; the worker sees SHM_MQ_DETACHED.
void
BackendSession::Release() {
	if (released_) {
		return;
	}
	released_ = true;
	End(false);
	if (req_) {
		shm_mq_detach(req_);
		req_ = nullptr;
	}
	if (resp_) {
		shm_mq_detach(resp_);
		resp_ = nullptr;
	}
	if (seg_) {
		dsm_detach(seg_);
		seg_ = nullptr;
	}
	if (arena_seg_) {
		DetachArena(arena_handle_);
		arena_seg_ = nullptr;
	}
}

[[noreturn]] static void
ThrowWorkerExited(bool running) {
	pg::ThrowWithSqlState(duckdb::ExceptionType::IO, "57P01",
	                      running ? "duckdb worker exited while the query was running"
	                              : "duckdb worker exited before accepting the query",
	                      "Retry the statement: the next one that needs the worker starts a new one.");
}

[[noreturn]] static void
ThrowWorkerNotStarted(const std::string &message) {
	pg::ThrowWithSqlState(duckdb::ExceptionType::IO, "57P03", message, "Retry the statement.");
}

// Finds the database's worker or spawns one; waits until it is running.
void
BackendSession::EnsureWorker() {
	auto &settings = WorkerInternals::SettingsOf(*g_worker);
	for (int waited_ms = 0;;) {
		WorkerEntry *entry;
		SpinLockAcquire(&g_shmem->lock);
		entry = FindEntry(dboid_);
		if (entry && entry->state == WORKER_RUNNING) {
			worker_gen_ = entry->generation;
			arena_handle_ = entry->arena_handle;
			SpinLockRelease(&g_shmem->lock);
			return;
		}
		if (entry && entry->state == WORKER_STARTING) {
			// A claim whose backend died before any worker took it over is withdrawn.
			bool orphaned = entry->pid == 0 && kill(entry->starter_pid, 0) != 0;
			if (orphaned) {
				entry->state = WORKER_EMPTY;
			}
			SpinLockRelease(&g_shmem->lock);
			if (orphaned) {
				continue;
			}
			if (waited_ms > SPAWN_TIMEOUT_MS) {
				ThrowWorkerNotStarted(
				    duckdb::StringUtil::Format("duckdb worker for database %u did not start", dboid_));
			}
			CheckInterrupts();
			WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 10, PG_WAIT_EXTENSION);
			ResetLatch(MyLatch);
			waited_ms += 10;
			continue;
		}
		for (auto &candidate : g_shmem->entries) {
			if (candidate.state == WORKER_EMPTY) {
				entry = &candidate;
				break;
			}
		}
		if (!entry) {
			SpinLockRelease(&g_shmem->lock);
			pg::ThrowWithSqlState(
			    duckdb::ExceptionType::IO, "53400",
			    duckdb::StringUtil::Format("too many databases with a duckdb worker (maximum %d)", MAX_WORKERS));
		}
		MemSet(entry, 0, sizeof(WorkerEntry));
		entry->dboid = dboid_;
		entry->state = WORKER_STARTING;
		entry->starter_pid = MyProcPid;
		entry->claim = ++g_shmem->next_claim;
		uint32 claim = entry->claim;
		SpinLockRelease(&g_shmem->lock);

		BackgroundWorker bgw;
		MemSet(&bgw, 0, sizeof(BackgroundWorker));
		bgw.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
		bgw.bgw_start_time = BgWorkerStart_RecoveryFinished;
		bgw.bgw_restart_time = BGW_NEVER_RESTART;
		snprintf(bgw.bgw_library_name, BGW_MAXLEN, "%s", settings.library_name);
		snprintf(bgw.bgw_function_name, BGW_MAXLEN, "%s", settings.function_name);
		snprintf(bgw.bgw_name, BGW_MAXLEN, "%s (db %u)", settings.name, dboid_);
		snprintf(bgw.bgw_type, BGW_MAXLEN, "%s", settings.name);
		bgw.bgw_main_arg = ObjectIdGetDatum(dboid_);
		memcpy(bgw.bgw_extra, &claim, sizeof(claim)); // the worker must find this claim
		bgw.bgw_notify_pid = MyProcPid;

		BackgroundWorkerHandle *handle;
		bool registered = RegisterDynamicBackgroundWorker(&bgw, &handle);
		if (!registered) {
			SpinLockAcquire(&g_shmem->lock);
			if (entry->state == WORKER_STARTING && entry->starter_pid == MyProcPid) {
				entry->state = WORKER_EMPTY;
			}
			SpinLockRelease(&g_shmem->lock);
			pg::ThrowWithSqlState(duckdb::ExceptionType::IO, "53400",
			                      "could not register the duckdb worker; consider raising max_worker_processes");
		}

		for (int spawn_ms = 0;; spawn_ms += 10) {
			pid_t pid;
			BgwHandleStatus status = GetBackgroundWorkerPid(handle, &pid);
			SpinLockAcquire(&g_shmem->lock);
			bool running = entry->state == WORKER_RUNNING && entry->dboid == dboid_;
			if (running) {
				worker_gen_ = entry->generation;
				arena_handle_ = entry->arena_handle;
			}
			bool stopped = status == BGWH_STOPPED;
			if (stopped && entry->state == WORKER_STARTING && entry->starter_pid == MyProcPid) {
				entry->state = WORKER_EMPTY;
			}
			char start_error[sizeof(entry->start_error)] = "";
			char start_sqlstate[sizeof(entry->start_sqlstate)] = "";
			if (stopped && !running && entry->claim == claim) {
				strlcpy(start_error, entry->start_error, sizeof(start_error));
				strlcpy(start_sqlstate, entry->start_sqlstate, sizeof(start_sqlstate));
			}
			SpinLockRelease(&g_shmem->lock);
			if (running) {
				return;
			}
			if (stopped) {
				if (start_error[0]) {
					pg::ThrowWithSqlState(duckdb::ExceptionType::IO, start_sqlstate,
					                      duckdb::StringUtil::Format("duckdb worker failed to start: %s", start_error));
				}
				ThrowWorkerNotStarted(duckdb::StringUtil::Format(
				    "duckdb worker for database %u failed to start; see the server log", dboid_));
			}
			if (spawn_ms > SPAWN_TIMEOUT_MS) {
				TerminateBackgroundWorker(handle);
				SpinLockAcquire(&g_shmem->lock);
				if (entry->state == WORKER_STARTING && entry->starter_pid == MyProcPid) {
					entry->state = WORKER_EMPTY;
				}
				SpinLockRelease(&g_shmem->lock);
				ThrowWorkerNotStarted(
				    duckdb::StringUtil::Format("duckdb worker for database %u did not start", dboid_));
			}
			CheckInterrupts();
			WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 10, PG_WAIT_EXTENSION);
			ResetLatch(MyLatch);
		}
	}
}

// Posts {handle, nonce} on the worker's mailbox and wakes it.
void
BackendSession::Post() {
	auto *hdr = (SessionHeader *)dsm_segment_address(seg_);
	for (;;) {
		Latch *latch = nullptr;
		SpinLockAcquire(&g_shmem->lock);
		WorkerEntry *entry = FindEntry(dboid_);
		bool gone = !entry || entry->state != WORKER_RUNNING || entry->generation != worker_gen_;
		if (!gone && entry->mailbox_count < MAILBOX_CAP) {
			uint32 slot = (entry->mailbox_head + entry->mailbox_count) % MAILBOX_CAP;
			entry->mailbox[slot].handle = dsm_segment_handle(seg_);
			entry->mailbox[slot].nonce = hdr->nonce;
			entry->mailbox_count++;
			latch = entry->latch;
		}
		SpinLockRelease(&g_shmem->lock);
		if (gone) {
			ThrowWorkerExited(false);
		}
		if (latch) {
			SetLatch(latch);
			posted_ = true;
			return;
		}
		CheckInterrupts();
		WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 10, PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);
	}
}

void
BackendSession::CheckInterrupts() {
	// Callers may hold cancel interrupts off, like the CustomScan node does.
	if (pg::QueryInterruptPending(true)) {
		Release();
		ThrowQueryInterrupt("DuckdbWorker");
	}
}

bool
BackendSession::WorkerAttached() {
	return shm_mq_get_sender(resp_mq_) != nullptr;
}

// Sends a frame on the request ring, waiting for room.
void
BackendSession::Send(const std::string &frame) {
	for (;;) {
		shm_mq_result res = SendNowait(req_, frame);
		if (res == SHM_MQ_SUCCESS) {
			return;
		}
		if (res == SHM_MQ_DETACHED) {
			ThrowWorkerExited(true);
		}
		WaitForWorker();
	}
}

// One wait step of the service loop: interrupts, worker liveness, latch.
void
BackendSession::WaitForWorker() {
	CheckInterrupts();
	SpinLockAcquire(&g_shmem->lock);
	WorkerEntry *entry = FindEntry(dboid_);
	bool gone = !entry || entry->state != WORKER_RUNNING || entry->generation != worker_gen_;
	SpinLockRelease(&g_shmem->lock);
	if (gone) {
		ThrowWorkerExited(WorkerAttached());
	}
	WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 1000, PG_WAIT_EXTENSION);
	ResetLatch(MyLatch);
}

// TODO: one segment per backend, reused across statements, instead of one per dispatch.
void
BackendSession::Open(QueryFrame &frame) {
	EnsureWorker();

	// Handles live in TopMemoryContext: a longjmp must not free them before Release.
	MemoryContext old_context = MemoryContextSwitchTo(TopMemoryContext);
	seg_ = PostgresFunctionGuard(dsm_create, SEGMENT_SIZE, 0);
	dsm_pin_mapping(seg_);
	char *base = (char *)dsm_segment_address(seg_);
	auto *hdr = (SessionHeader *)base;
	SpinLockAcquire(&g_shmem->lock);
	hdr->nonce = ++g_shmem->next_nonce;
	SpinLockRelease(&g_shmem->lock);
	hdr->backend_pid = MyProcPid;
	req_mq_ = shm_mq_create(base + REQUEST_OFFSET, REQUEST_RING);
	shm_mq_set_sender(req_mq_, MyProc);
	resp_mq_ = shm_mq_create(base + RESPONSE_OFFSET, RESPONSE_RING);
	shm_mq_set_receiver(resp_mq_, MyProc);
	req_ = shm_mq_attach(req_mq_, seg_, nullptr);
	resp_ = shm_mq_attach(resp_mq_, seg_, nullptr);
	MemoryContextSwitchTo(old_context);

	arena_seg_ = AttachArena(arena_handle_);
	if (!arena_seg_) {
		ThrowWorkerExited(false);
	}
	auto *arena = (ArenaHeader *)dsm_segment_address(arena_seg_);
	if (ARENA_PAGES_OFFSET + (Size)arena->page_size * arena->page_count > dsm_segment_map_length(arena_seg_)) {
		pg::ThrowProtocolError("duckdb worker arena header does not match its segment");
	}
	arena_page_size_ = arena->page_size;
	arena_page_count_ = arena->page_count;
	arena_base_ = (char *)arena + ARENA_PAGES_OFFSET;

	Post();
	Send(EncodeQueryFrame(frame));
}

void
BackendSession::End(bool in_statement) {
	if (ended_) {
		return;
	}
	ended_ = true;
	WorkerInternals::DispatchEnded(worker_, id_, in_statement);
}

void
BackendSession::FreeHeldPage() {
	if (held_page_ == NO_PAGE || released_) {
		return;
	}
	uint32 page = held_page_;
	held_page_ = NO_PAGE;
	FreePage(page);
}

void
BackendSession::FreePage(uint32 page) {
	std::string frame = EncodeChunkFreeFrame(page);
	for (;;) {
		shm_mq_result res = SendNowait(req_, frame);
		if (res == SHM_MQ_SUCCESS || res == SHM_MQ_DETACHED) {
			return; // a closed session has reclaimed its pages already
		}
		WaitForWorker();
	}
}

char *
BackendSession::PageAddress(uint32 page) {
	if (page >= arena_page_count_) {
		pg::ThrowProtocolError("duckdb worker referenced an invalid arena page");
	}
	return arena_base_ + (size_t)page * arena_page_size_;
}

duckdb::unique_ptr<duckdb::DataChunk>
BackendSession::ReceiveOne(bool &received) {
	Size len;
	void *data;
	received = false;
	if (released_) {
		pg::ThrowProtocolError("duckdb worker session was closed with its transaction");
	}
	shm_mq_result res = shm_mq_receive(resp_, &len, &data, true);
	if (res == SHM_MQ_WOULD_BLOCK) {
		WaitForWorker();
		return nullptr;
	}
	if (res == SHM_MQ_DETACHED) {
		ThrowWorkerExited(true);
	}
	received = true;
	auto *bytes = (const char *)data;
	switch (DecodeFrameTag(bytes, len)) {
	case FrameTag::SCHEMA:
		schema_ = DecodeSchemaFrame(bytes, len);
		have_schema_ = true;
		return nullptr;
	case FrameTag::CHUNK_REF: {
		uint32 page = DecodeChunkRefFrame(bytes, len);
		char *address = PageAddress(page);
		held_page_ = page;
		bool in_place;
		auto chunk = reader_.Read(address, arena_page_size_, schema_.types, in_place);
		if (!in_place) {
			// Copied out: the page goes back before the next part is awaited.
			FreeHeldPage();
		}
		return chunk;
	}
	case FrameTag::DONE:
		done_ = true;
		End(true);
		return nullptr;
	case FrameTag::QUERY_ERROR: {
		done_ = true;
		query_failed_ = true;
		auto error = DecodeErrorFrame(bytes, len);
		try {
			End(true);
		} catch (std::exception &) {
		}
		error.Throw();
	}
	case FrameTag::RPC: {
		std::vector<uint32_t> pages;
		std::string request = DecodeRpcFrame(bytes, len, pages);
		std::vector<char *> addresses;
		for (uint32 page : pages) {
			addresses.push_back(PageAddress(page));
		}
		uint32_t pages_used = 0;
		std::string reply =
		    WorkerInternals::ServeRequest(worker_, id_, request, addresses, arena_page_size_, pages_used);
		Send(EncodeRpcReplyFrame(reply, pages_used));
		// A request can take long, and the worker may have the next frame ready already.
		CheckInterrupts();
		return nullptr;
	}
	default:
		pg::ThrowProtocolError("unexpected frame from the duckdb worker");
	}
}

const ResultSchema &
BackendSession::Schema() {
	while (!have_schema_ && !done_) {
		bool received;
		auto chunk = ReceiveOne(received);
		if (chunk) {
			pg::ThrowProtocolError("duckdb worker sent a chunk before the schema");
		}
	}
	return schema_;
}

duckdb::unique_ptr<duckdb::DataChunk>
BackendSession::Fetch() {
	FreeHeldPage();
	while (!done_) {
		bool received;
		auto chunk = ReceiveOne(received);
		if (chunk) {
			return chunk;
		}
	}
	return nullptr;
}

/* ------------------------------------------------------------------------
 * Worker side
 * ------------------------------------------------------------------------ */

namespace {

struct WorkerSession {
	dsm_segment *seg = nullptr;
	shm_mq *req_mq = nullptr;
	shm_mq *resp_mq = nullptr;
	shm_mq_handle *req = nullptr;
	shm_mq_handle *resp = nullptr;
	int backend_pid = 0;
	duckdb::shared_ptr<duckdb::Connection> con; // guarded by g_transactions_mu once started
	bool in_transaction = false;                // con is the backend transaction's; same guard
	bool on_backend_connection = false;         // con is the backend's kept connection; same guard
	QueryFrame frame;
	std::thread thread;
	bool started = false;  // main thread only
	bool detached = false; // main thread only
	std::string inflight;  // frame being sent; main thread only
	std::atomic<bool> done {false};

	// Shared between the main thread and the session's DuckDB threads.
	std::mutex mu;
	std::condition_variable cv;
	std::deque<std::string> outbox;
	size_t outbox_bytes = 0;
	std::atomic<bool> cancelled {false};
	// RPC_ACQUIRING: a thread holds the request slot and takes the pages to lend.
	enum { RPC_NONE, RPC_ACQUIRING, RPC_PENDING, RPC_REPLIED, RPC_FAILED } rpc = RPC_NONE;
	std::string rpc_reply;
	uint32 rpc_pages_used = 0;

	// Arena pages, guarded by g_arena.mu.
	uint64 serial = 0;           // names the session to the pages lent on its behalf
	uint32 credit = 0;           // reserved pages not in use
	uint32 overflow_held = 0;    // result pages taken from the shared overflow
	std::vector<uint32> writing; // taken, not yet referenced by a frame
	std::vector<uint32> held;    // referenced by a frame; the backend frees them
	std::vector<uint32> lent;    // SessionPages: rows the backend writes and the worker reads
	uint32 lent_in_place = 0;    // those of them that are overflow pages read in place
};

// Page accounting, guarded by mu. free_pages always holds at least
// reserved_outstanding pages, so a session with credit never waits, and the
// overflow leaves `unadmitted` pages alone, so a session can always be admitted.
// A result page is held until the backend consumed it, which never depends on
// the arena. A request that lends pages waits for its first page only and
// takes the others from free overflow in the same step, so it holds nothing
// while it waits. A lent page may stay referenced by DuckDB for as long as it
// likes only if it came from the overflow and the session holds at most
// lend_quota such pages; any other lent page (from the session's reserve, or
// from the overflow beyond the quota) goes back before DuckDB runs on, so the
// reserve always returns to the session and the scans of one session keep a
// bounded part of the overflow. specs/tla/SharedArena.tla models these rules.
struct Arena {
	dsm_segment *seg = nullptr;
	char *base = nullptr;
	uint32 page_size = 0;
	uint32 page_count = 0;
	std::mutex mu;
	std::condition_variable cv;
	std::vector<uint32> free_pages;
	uint32 reserved_outstanding = 0;
	uint32 unadmitted = 0;                                // reservations of the sessions that can still be admitted
	uint32 lend_quota = 1;                                // overflow pages one session may hold to read in place
	std::unordered_map<uint64, WorkerSession *> sessions; // by serial, while their pages are accounted
	uint64 next_serial = 0;
	WorkerEntry *entry = nullptr;
} g_arena;

// Caller holds g_arena.mu.
void
PublishFreePages() {
	pg_atomic_write_u32(&g_arena.entry->arena_free_pages, (uint32)g_arena.free_pages.size());
}

// Free pages that are promised to no session, admitted or not. Caller holds g_arena.mu.
uint32
FreeOverflow() {
	size_t promised = (size_t)g_arena.reserved_outstanding + g_arena.unadmitted;
	return g_arena.free_pages.size() > promised ? (uint32)(g_arena.free_pages.size() - promised) : 0;
}

bool
OverflowAvailable() {
	return FreeOverflow() > 0;
}

// The DuckDB transaction kept open for a backend's transaction, on one
// connection shared by that transaction's sessions.
struct BackendTransaction {
	int64_t backend_start;
	uint32_t local_transaction_id;
	duckdb::shared_ptr<duckdb::Connection> con;
	int users = 0;                   // sessions whose thread is running
	WorkerSession *runner = nullptr; // the session whose query the connection runs
};

// The connection kept for a backend: it carries the backend's session-local state.
struct BackendConnection {
	int64_t backend_start;
	uint32_t epoch;
	duckdb::shared_ptr<duckdb::Connection> con;
	WorkerSession *runner = nullptr; // the session whose query the connection runs
};

std::vector<std::unique_ptr<WorkerSession>> g_sessions;
std::mutex g_transactions_mu;
std::condition_variable g_transactions_cv;
std::unordered_map<int, BackendTransaction> g_transactions;       // by backend pid
std::unordered_map<int, BackendConnection> g_backend_connections; // by backend pid; guarded by g_transactions_mu
std::mutex g_ctx_mutex;
// The last entry answers: sessions of one transaction share a connection.
std::unordered_map<duckdb::ClientContext *, std::vector<WorkerSession *>> g_ctx_sessions;
duckdb::DuckDB *g_db = nullptr;
Oid g_worker_dboid = InvalidOid;
std::atomic<bool> g_engine_invalidated {false};

WorkerSession *
SessionFor(duckdb::ClientContext &context) {
	std::lock_guard<std::mutex> lock(g_ctx_mutex);
	auto it = g_ctx_sessions.find(&context);
	return it == g_ctx_sessions.end() ? nullptr : it->second.back();
}

LocalTransactionId
LocalTransactionIdOf(PGPROC *proc) {
#if PG_VERSION_NUM >= 170000
	return proc->vxid.lxid;
#else
	return proc->lxid;
#endif
}

void
RollbackTransaction(BackendTransaction &transaction) {
	try {
		transaction.con->Rollback();
	} catch (std::exception &) {
	}
}

// Session thread: picks the session's connection. A transaction of the same
// backend that the frame does not continue has ended without a commit. Outside
// a transaction the backend's kept connection serves, unless it still streams
// another result to the same backend (a nested dispatch).
void
AcquireConnection(WorkerSession &s) {
	auto &frame = s.frame;
	std::unique_lock<std::mutex> lock(g_transactions_mu);
	for (;;) {
		auto it = g_transactions.find(s.backend_pid);
		if (it != g_transactions.end()) {
			auto &transaction = it->second;
			if (frame.in_transaction && !frame.begins_transaction && transaction.backend_start == frame.backend_start &&
			    transaction.local_transaction_id == frame.local_transaction_id) {
				transaction.users++;
				s.con = transaction.con;
				s.in_transaction = true;
				return;
			}
			if (transaction.users == 0) {
				RollbackTransaction(transaction);
				g_transactions.erase(it);
				continue;
			}
		} else {
			auto kept = g_backend_connections.find(s.backend_pid);
			// A cancelled runner is about to let go of the connection.
			if (kept == g_backend_connections.end() || !kept->second.runner || !kept->second.runner->cancelled) {
				break;
			}
		}
		g_transactions_cv.wait(lock);
		if (s.cancelled) {
			throw duckdb::InterruptException();
		}
	}
	auto &kept = g_backend_connections[s.backend_pid];
	if (!kept.runner) {
		if (!kept.con || kept.backend_start != frame.backend_start || kept.epoch != frame.connection_epoch) {
			kept.backend_start = frame.backend_start;
			kept.epoch = frame.connection_epoch;
			kept.con = s.con;
		}
		kept.runner = &s;
		s.con = kept.con;
		s.on_backend_connection = true;
	}
	if (!frame.in_transaction) {
		return;
	}
	if (!frame.begins_transaction) {
		pg::ThrowWithSqlState(duckdb::ExceptionType::IO, "40001", "the duckdb worker no longer holds this transaction",
		                      "Roll back and retry the transaction.");
	}
	s.con->BeginTransaction();
	g_transactions[s.backend_pid] = {frame.backend_start, frame.local_transaction_id, s.con, 1, nullptr};
	s.in_transaction = true;
}

// Session thread: a transaction that is no longer open (committed) goes away with its last session.
void
ReleaseConnection(WorkerSession &s) {
	// A transaction the statement itself opened does not outlive it.
	if (s.con && !s.in_transaction && s.con->context->transaction.HasActiveTransaction()) {
		try {
			s.con->Rollback();
		} catch (std::exception &) {
		}
	}
	std::lock_guard<std::mutex> lock(g_transactions_mu);
	if (s.on_backend_connection) {
		auto kept = g_backend_connections.find(s.backend_pid);
		if (kept != g_backend_connections.end() && kept->second.runner == &s) {
			kept->second.runner = nullptr;
		}
	}
	if (s.in_transaction) {
		auto it = g_transactions.find(s.backend_pid);
		auto &transaction = it->second;
		if (transaction.runner == &s) {
			transaction.runner = nullptr;
		}
		if (--transaction.users == 0 && !transaction.con->context->transaction.HasActiveTransaction()) {
			g_transactions.erase(it);
		}
	}
	g_transactions_cv.notify_all();
}

// Main thread: roll back the transactions whose backend transaction is gone
// and drop the connections of backends that exited.
void
RollbackEndedTransactions() {
	std::lock_guard<std::mutex> lock(g_transactions_mu);
	static TimestampTz last_sweep = 0;
	TimestampTz now = GetCurrentTimestamp();
	if (TimestampDifferenceExceeds(last_sweep, now, 1000)) {
		last_sweep = now;
		for (auto it = g_backend_connections.begin(); it != g_backend_connections.end();) {
			if (it->second.runner || BackendPidGetProc(it->first)) {
				++it;
			} else {
				it = g_backend_connections.erase(it);
			}
		}
	}
	for (auto it = g_transactions.begin(); it != g_transactions.end();) {
		auto &transaction = it->second;
		PGPROC *proc = transaction.users == 0 ? BackendPidGetProc(it->first) : nullptr;
		if (transaction.users > 0 || (proc && LocalTransactionIdOf(proc) == transaction.local_transaction_id)) {
			++it;
			continue;
		}
		RollbackTransaction(transaction);
		it = g_transactions.erase(it);
	}
}

// Session thread: a reserved page if the session has credit left, else an
// overflow page beyond what other sessions are promised.
uint32
AcquirePage(WorkerSession &s) {
	std::unique_lock<std::mutex> lock(g_arena.mu);
	g_arena.cv.wait(lock, [&] { return s.cancelled || s.credit > 0 || OverflowAvailable(); });
	if (s.cancelled) {
		throw duckdb::InterruptException();
	}
	uint32 page = g_arena.free_pages.back();
	g_arena.free_pages.pop_back();
	if (s.credit > 0) {
		s.credit--;
		g_arena.reserved_outstanding--;
	} else {
		s.overflow_held++;
	}
	s.writing.push_back(page);
	PublishFreePages();
	return page;
}

// The thread that holds the session's request slot: up to `want` pages to lend
// to the backend, all taken in one step. Waits for the first page only. That
// one is an overflow page to read in place while the session is within its
// quota; at the quota a reserved page, or else an overflow page, to copy out;
// a reserved page when no overflow is free. Further pages only follow a page
// read in place, and only from free overflow within the quota.
SessionPages
AcquireLentPages(WorkerSession &s, uint32 want) {
	std::unique_lock<std::mutex> lock(g_arena.mu);
	g_arena.cv.wait(lock, [&] { return s.cancelled || s.credit > 0 || OverflowAvailable(); });
	if (s.cancelled) {
		throw duckdb::InterruptException();
	}
	uint32 overflow = FreeOverflow();
	bool in_place = overflow > 0 && s.lent_in_place < g_arena.lend_quota;
	bool reserved = !in_place && s.credit > 0;
	uint32 count = 1;
	if (in_place) {
		count = std::min({want, overflow, g_arena.lend_quota - s.lent_in_place});
		s.lent_in_place += count;
	}
	if (reserved) {
		s.credit--;
		g_arena.reserved_outstanding--;
	}
	SessionPages pages;
	for (uint32 i = 0; i < count; i++) {
		uint32 page = g_arena.free_pages.back();
		g_arena.free_pages.pop_back();
		s.lent.push_back(page);
		pages.push_back(WorkerInternals::MakeSessionPage(
		    s.serial, page, g_arena.base + (size_t)page * g_arena.page_size, g_arena.page_size, reserved, in_place));
	}
	pg_atomic_fetch_add_u64(&g_arena.entry->page_requests, 1);
	pg_atomic_fetch_add_u64(&g_arena.entry->lent_pages, count);
	PublishFreePages();
	return pages;
}

// Any thread, also after the session closed: its pages went back then.
void
ReturnLentPage(uint64 serial, uint32 page, bool reserved, bool in_place) {
	std::lock_guard<std::mutex> lock(g_arena.mu);
	auto entry = g_arena.sessions.find(serial);
	if (entry == g_arena.sessions.end()) {
		return;
	}
	auto &s = *entry->second;
	auto lent = std::find(s.lent.begin(), s.lent.end(), page);
	if (lent == s.lent.end()) {
		return;
	}
	s.lent.erase(lent);
	g_arena.free_pages.push_back(page);
	if (reserved) {
		s.credit++;
		g_arena.reserved_outstanding++;
	}
	if (in_place) {
		s.lent_in_place--;
	}
	PublishFreePages();
	g_arena.cv.notify_all();
}

// Session thread: the page is written and about to be referenced by a frame.
void
PublishPage(WorkerSession &s, uint32 page) {
	std::lock_guard<std::mutex> lock(g_arena.mu);
	s.writing.erase(std::find(s.writing.begin(), s.writing.end(), page));
	s.held.push_back(page);
}

// Main thread: the backend is done with one of the session's pages.
void
FreePage(WorkerSession &s, uint32 page) {
	std::lock_guard<std::mutex> lock(g_arena.mu);
	auto it = std::find(s.held.begin(), s.held.end(), page);
	if (it == s.held.end()) {
		return;
	}
	s.held.erase(it);
	g_arena.free_pages.push_back(page);
	if (s.overflow_held > 0) {
		s.overflow_held--;
	} else {
		s.credit++;
		g_arena.reserved_outstanding++;
	}
	PublishFreePages();
	g_arena.cv.notify_all();
}

// Main thread, after the session thread exited: everything goes back.
void
ReclaimPages(WorkerSession &s) {
	std::lock_guard<std::mutex> lock(g_arena.mu);
	for (uint32 page : s.held) {
		g_arena.free_pages.push_back(page);
	}
	for (uint32 page : s.writing) {
		g_arena.free_pages.push_back(page);
	}
	for (uint32 page : s.lent) {
		g_arena.free_pages.push_back(page);
	}
	s.held.clear();
	s.writing.clear();
	s.lent.clear();
	s.lent_in_place = 0;
	g_arena.sessions.erase(s.serial);
	g_arena.reserved_outstanding -= s.credit;
	s.credit = 0;
	s.overflow_held = 0;
	PublishFreePages();
	g_arena.cv.notify_all();
}

// Main thread: promise `count` pages to a session about to be admitted.
bool
ReservePages(uint32 count) {
	std::lock_guard<std::mutex> lock(g_arena.mu);
	if (g_arena.free_pages.size() - g_arena.reserved_outstanding < count) {
		return false;
	}
	g_arena.reserved_outstanding += count;
	return true;
}

// Main thread: keep `unadmitted` pages out of the overflow for future
// admissions, and let the scans of one session read `lend_quota` overflow
// pages in place.
void
SetAdmissionLimits(uint32 unadmitted, uint32 lend_quota) {
	std::lock_guard<std::mutex> lock(g_arena.mu);
	g_arena.unadmitted = unadmitted;
	g_arena.lend_quota = lend_quota;
	g_arena.cv.notify_all();
}

void
UnreservePages(uint32 count) {
	std::lock_guard<std::mutex> lock(g_arena.mu);
	g_arena.reserved_outstanding -= count;
	g_arena.cv.notify_all();
}

// Session thread: queue a frame for the main thread; dropped once cancelled.
void
PushFrame(WorkerSession &s, std::string frame) {
	{
		std::unique_lock<std::mutex> lock(s.mu);
		s.cv.wait(lock, [&] { return s.cancelled || s.outbox_bytes < OUTBOX_LIMIT; });
		if (s.cancelled) {
			return;
		}
		s.outbox_bytes += frame.size();
		s.outbox.push_back(std::move(frame));
	}
	SetLatch(MyLatch);
}

void
RewriteChunkText(WorkerSession &s, duckdb::DataChunk &chunk) {
	for (idx_t col = 0; col < chunk.ColumnCount(); col++) {
		if (chunk.data[col].GetType().id() != duckdb::LogicalTypeId::VARCHAR) {
			continue;
		}
		for (idx_t row = 0; row < chunk.size(); row++) {
			auto value = chunk.GetValue(col, row);
			if (value.IsNull()) {
				continue;
			}
			std::string text = duckdb::StringValue::Get(value);
			WorkerInternals::RewriteText(*g_worker, s.frame, text);
			chunk.SetValue(col, row, duckdb::Value(text));
		}
	}
}

// Returns the frames that end the session; the caller sends them once the
// connection is released, so the backend's next query finds it free.
std::vector<std::string>
RunSessionQuery(WorkerSession &s) {
	auto &con = *s.con;
	WorkerInternals::ConfigureSession(*g_worker, con, s.frame);
	if (s.in_transaction) {
		std::lock_guard<std::mutex> lock(g_transactions_mu);
		g_transactions.find(s.backend_pid)->second.runner = &s;
	}

	// Of several statements, the last one produces the session's result.
	auto statements = con.ExtractStatements(s.frame.sql);
	for (auto &statement : statements) {
		WorkerInternals::VetStatement(*g_worker, con, s.frame, *statement);
	}
	for (idx_t i = 0; i + 1 < statements.size(); i++) {
		auto result = con.Query(std::move(statements[i]));
		if (result->HasError()) {
			result->ThrowError();
		}
	}
	auto prepared = statements.empty() ? con.Prepare(s.frame.sql) : con.Prepare(std::move(statements.back()));
	if (prepared->HasError()) {
		prepared->GetErrorObject().Throw();
	}
	ResultSchema schema;
	schema.bound_all_parameters = prepared->GetStatementProperties().bound_all_parameters;
	schema.types = prepared->GetTypes();
	for (auto &name : prepared->GetNames()) {
		schema.names.push_back(name.GetIdentifierName());
	}
	if (s.frame.describe_only) {
		return {EncodeSchemaFrame(schema), EncodeDoneFrame()};
	}
	PushFrame(s, EncodeSchemaFrame(schema));

	duckdb::identifier_map_t<duckdb::BoundParameterData> named_values;
	for (auto &param : s.frame.params) {
		duckdb::Identifier name(param.first);
		if (prepared->GetNamedParameterMap().count(name)) {
			named_values[name] = duckdb::BoundParameterData(param.second);
		}
	}
	auto submitted = prepared->Submit(named_values);
	if (submitted->HasError()) {
		submitted->ThrowError();
	}
	duckdb::QueryResultStream<> stream(std::move(submitted));
	PageWriter writer;
	while (auto chunk = stream.Fetch()) {
		if (chunk->size() == 0) {
			break;
		}
		if (s.frame.rewrite_output) {
			RewriteChunkText(s, *chunk);
		}
		// The backend reads rows in place by the types of the schema it was sent.
		writer.Begin(*chunk, chunk->GetTypes() == schema.types);
		while (!writer.Done()) {
			uint32 page = AcquirePage(s);
			writer.WriteNext(g_arena.base + (size_t)page * g_arena.page_size, g_arena.page_size);
			PublishPage(s, page);
			PushFrame(s, EncodeChunkRefFrame(page));
		}
	}
	// A stream reports an execution or commit error as its end.
	if (stream.HasError()) {
		stream.GetErrorObject().Throw();
	}
	return {EncodeDoneFrame()};
}

void
SessionThreadMain(WorkerSession *s) {
	duckdb::ClientContext *context = nullptr;
	std::vector<std::string> last_frames;
	try {
		AcquireConnection(*s);
		context = s->con->context.get();
		{
			std::lock_guard<std::mutex> lock(g_ctx_mutex);
			g_ctx_sessions[context].push_back(s);
		}
		last_frames = RunSessionQuery(*s);
	} catch (std::exception &ex) {
		duckdb::ErrorData error(ex);
		std::string message = error.RawMessage().empty() ? error.Message() : error.RawMessage();
		WorkerInternals::RewriteText(*g_worker, s->frame, message);
		last_frames = {EncodeErrorFrame(ErrorWithMessage(error, message))};
	}
	if (duckdb::ValidChecker::IsInvalidated(*g_db->instance)) {
		g_engine_invalidated = true;
	}
	if (context) {
		std::lock_guard<std::mutex> lock(g_ctx_mutex);
		auto &sessions = g_ctx_sessions[context];
		sessions.erase(std::find(sessions.begin(), sessions.end(), s));
		if (sessions.empty()) {
			g_ctx_sessions.erase(context);
		}
	}
	ReleaseConnection(*s);
	for (auto &frame : last_frames) {
		PushFrame(*s, std::move(frame));
	}
	s->done = true;
	SetLatch(MyLatch);
}

void
StartSessionThread(WorkerSession &s) {
	s.started = true;
	ThreadSignalBlockGuard guard;
	s.thread = std::thread(SessionThreadMain, &s);
}

// The backend went away: interrupt the query, fail its RPC, drop its frames.
void
DetachSession(WorkerSession &s) {
	if (s.detached) {
		return;
	}
	s.detached = true;
	{
		std::lock_guard<std::mutex> lock(s.mu);
		s.cancelled = true;
		s.outbox.clear();
		s.outbox_bytes = 0;
		if (s.rpc == WorkerSession::RPC_PENDING) {
			s.rpc = WorkerSession::RPC_FAILED;
		}
	}
	s.cv.notify_all();
	{
		// Taking the arena mutex orders this after any predicate check in
		// AcquirePage that has not started waiting yet, so the wakeup is never lost.
		std::lock_guard<std::mutex> lock(g_arena.mu);
	}
	g_arena.cv.notify_all();
	if (s.started) {
		// The connection may be running another session's query by now.
		std::lock_guard<std::mutex> lock(g_transactions_mu);
		bool runs = true;
		if (s.in_transaction) {
			auto it = g_transactions.find(s.backend_pid);
			runs = it != g_transactions.end() && it->second.runner == &s;
		} else if (s.on_backend_connection) {
			auto it = g_backend_connections.find(s.backend_pid);
			runs = it != g_backend_connections.end() && it->second.runner == &s;
		}
		if (runs) {
			s.con->Interrupt();
		}
		g_transactions_cv.notify_all();
	}
}

void
PumpSession(WorkerSession &s) {
	while (!s.detached) {
		Size len;
		void *data;
		shm_mq_result res = shm_mq_receive(s.req, &len, &data, true);
		if (res == SHM_MQ_WOULD_BLOCK) {
			break;
		}
		if (res == SHM_MQ_DETACHED) {
			DetachSession(s);
			break;
		}
		auto *bytes = (const char *)data;
		switch (DecodeFrameTag(bytes, len)) {
		case FrameTag::QUERY:
			if (!s.started) {
				s.frame = DecodeQueryFrame(bytes, len);
				StartSessionThread(s);
			}
			break;
		case FrameTag::RPC_REPLY: {
			std::lock_guard<std::mutex> lock(s.mu);
			if (s.rpc == WorkerSession::RPC_PENDING) {
				s.rpc_reply = DecodeRpcReplyFrame(bytes, len, s.rpc_pages_used);
				s.rpc = WorkerSession::RPC_REPLIED;
			}
			s.cv.notify_all();
			break;
		}
		case FrameTag::CHUNK_FREE:
			FreePage(s, DecodeChunkFreeFrame(bytes, len));
			break;
		default:
			DetachSession(s);
			break;
		}
	}
	while (!s.detached) {
		if (s.inflight.empty()) {
			std::lock_guard<std::mutex> lock(s.mu);
			if (s.outbox.empty()) {
				break;
			}
			s.inflight = std::move(s.outbox.front());
			s.outbox.pop_front();
			s.outbox_bytes -= s.inflight.size();
			s.cv.notify_all();
		}
		shm_mq_result res = SendNowait(s.resp, s.inflight);
		if (res == SHM_MQ_SUCCESS) {
			s.inflight.clear();
			continue;
		}
		if (res == SHM_MQ_WOULD_BLOCK) {
			break; // the backend's receive sets our latch
		}
		DetachSession(s);
	}
}

bool
FramesDelivered(const std::unique_ptr<WorkerSession> &session) {
	auto &s = *session;
	if (s.detached) {
		return true;
	}
	std::lock_guard<std::mutex> lock(s.mu);
	return s.inflight.empty() && s.outbox.empty();
}

bool
SessionFinished(WorkerSession &s) {
	if (s.started && !s.done) {
		return false;
	}
	if (s.detached) {
		return true;
	}
	if (!s.started) {
		return false; // waiting for the QUERY frame
	}
	{
		std::lock_guard<std::mutex> lock(s.mu);
		if (!s.outbox.empty() || !s.inflight.empty()) {
			return false;
		}
	}
	// Pages stay the backend's until it frees them or detaches.
	std::lock_guard<std::mutex> lock(g_arena.mu);
	return s.held.empty() && s.writing.empty();
}

// The session's reservation is its credit from now on.
void
RegisterSessionPages(WorkerSession &s, uint32 reserved) {
	std::lock_guard<std::mutex> lock(g_arena.mu);
	s.serial = ++g_arena.next_serial;
	s.credit = reserved;
	g_arena.sessions[s.serial] = &s;
}

void
CloseSession(WorkerSession &s) {
	if (s.started) {
		s.thread.join();
	}
	ReclaimPages(s); // only after the join: the thread may have been writing a page
	shm_mq_detach(s.req);
	shm_mq_detach(s.resp);
	dsm_detach(s.seg);
}

void
ReapSessions() {
	for (auto it = g_sessions.begin(); it != g_sessions.end();) {
		if (SessionFinished(**it)) {
			CloseSession(**it);
			it = g_sessions.erase(it);
			SpinLockAcquire(&g_shmem->lock);
			WorkerEntry *entry = FindEntry(g_worker_dboid);
			if (entry && entry->pid == MyProcPid) {
				entry->active_sessions--;
			}
			SpinLockRelease(&g_shmem->lock);
		} else {
			++it;
		}
	}
}

bool
PopMailbox(MailboxEntry &out) {
	SpinLockAcquire(&g_shmem->lock);
	WorkerEntry *entry = FindEntry(g_worker_dboid);
	bool found = entry && entry->pid == MyProcPid && entry->mailbox_count > 0;
	if (found) {
		out = entry->mailbox[entry->mailbox_head];
		entry->mailbox_head = (entry->mailbox_head + 1) % MAILBOX_CAP;
		entry->mailbox_count--;
		entry->active_sessions++;
		entry->total_sessions++;
	}
	SpinLockRelease(&g_shmem->lock);
	return found;
}

void
UndoAdmission() {
	SpinLockAcquire(&g_shmem->lock);
	WorkerEntry *entry = FindEntry(g_worker_dboid);
	if (entry && entry->pid == MyProcPid) {
		entry->active_sessions--;
		entry->total_sessions--;
	}
	SpinLockRelease(&g_shmem->lock);
}

// Admits posted sessions while below capacity and while the arena can
// reserve their pages: attach, validate, connect.
void
AdmitSessions() {
	auto &settings = WorkerInternals::SettingsOf(*g_worker);
	for (;;) {
		uint32 max_sessions = (uint32)std::max(*settings.max_sessions, 1);
		uint32 reserved = std::min((uint32)std::max(*settings.reserved_pages, 1), g_arena.page_count);
		uint32 admitted = (uint32)g_sessions.size();
		// An equal part of the overflow for each session the worker can serve.
		uint64 promised = (uint64)max_sessions * reserved;
		uint32 overflow = g_arena.page_count > promised ? (uint32)(g_arena.page_count - promised) : 0;
		SetAdmissionLimits(admitted < max_sessions ? (max_sessions - admitted) * reserved : 0,
		                   std::max(overflow / max_sessions, 1u));
		if (admitted >= max_sessions) {
			return;
		}
		if (!ReservePages(reserved)) {
			return;
		}
		MailboxEntry entry;
		if (!PopMailbox(entry)) {
			UnreservePages(reserved);
			return;
		}
		if (dsm_find_mapping(entry.handle)) {
			UndoAdmission(); // a backend reposted a session we already serve
			UnreservePages(reserved);
			continue;
		}
		WorkerInternals::BeforeSession(*g_worker);
		dsm_segment *seg = dsm_attach(entry.handle);
		if (!seg) {
			UndoAdmission(); // the backend is gone; the segment with it
			UnreservePages(reserved);
			continue;
		}
		dsm_pin_mapping(seg);
		char *base = (char *)dsm_segment_address(seg);
		auto *hdr = (SessionHeader *)base;
		if (hdr->nonce != entry.nonce) {
			dsm_detach(seg); // the handle was reused by a newer session
			UndoAdmission();
			UnreservePages(reserved);
			continue;
		}
		auto session = std::make_unique<WorkerSession>();
		session->backend_pid = hdr->backend_pid;
		session->seg = seg;
		session->req_mq = (shm_mq *)(base + REQUEST_OFFSET);
		session->resp_mq = (shm_mq *)(base + RESPONSE_OFFSET);
		MemoryContext old_context = MemoryContextSwitchTo(TopMemoryContext);
		shm_mq_set_receiver(session->req_mq, MyProc);
		shm_mq_set_sender(session->resp_mq, MyProc);
		session->req = shm_mq_attach(session->req_mq, seg, nullptr);
		session->resp = shm_mq_attach(session->resp_mq, seg, nullptr);
		MemoryContextSwitchTo(old_context);
		try {
			session->con = duckdb::make_shared_ptr<duckdb::Connection>(*g_db);
		} catch (std::exception &) {
			shm_mq_detach(session->req);
			shm_mq_detach(session->resp);
			dsm_detach(seg);
			UndoAdmission();
			UnreservePages(reserved);
			continue;
		}
		RegisterSessionPages(*session, reserved);
		g_sessions.push_back(std::move(session));
		// Its QUERY frame may have arrived before we attached, when no latch could be set.
		SetLatch(MyLatch);
	}
}

// Exit path: interrupt every session, join its thread, detach everything.
void
DrainSessions() {
	for (auto &s : g_sessions) {
		DetachSession(*s);
	}
	for (auto &s : g_sessions) {
		CloseSession(*s);
	}
	g_sessions.clear();
}

void
WorkerExitCallback(int, Datum) {
	DrainSessions();
	g_transactions.clear();
	g_backend_connections.clear();
	SpinLockAcquire(&g_shmem->lock);
	WorkerEntry *entry = FindEntry(g_worker_dboid);
	if (entry && entry->pid == MyProcPid) {
		entry->state = WORKER_EMPTY;
		entry->pid = 0;
		entry->latch = nullptr;
		entry->active_sessions = 0;
	}
	SpinLockRelease(&g_shmem->lock);
}

void
WorkerMainLoop(DuckdbWorker &worker, Oid dboid) {
	g_in_worker = true;
	g_main_thread = std::this_thread::get_id();
	g_worker_dboid = dboid;

	uint32 claim;
	memcpy(&claim, MyBgworkerEntry->bgw_extra, sizeof(claim));
	SpinLockAcquire(&g_shmem->lock);
	WorkerEntry *entry = FindEntry(dboid);
	bool claimed = entry && entry->state == WORKER_STARTING && entry->claim == claim;
	if (claimed) {
		entry->pid = MyProcPid;
	}
	SpinLockRelease(&g_shmem->lock);
	if (!claimed) {
		proc_exit(0); // the spawn timed out and was withdrawn
	}
	before_shmem_exit(WorkerExitCallback, 0);

	BackgroundWorkerInitializeConnectionByOid(dboid, InvalidOid, 0);

	StartTransactionCommand();
	PushActiveSnapshot(GetTransactionSnapshot());
	try {
		g_db = &WorkerInternals::Prime(worker);
	} catch (std::exception &ex) {
		duckdb::ErrorData error(ex);
		auto message = error.Message();
		int sqlerrcode = pg::GetErrorFields(error).sqlerrcode;
		SpinLockAcquire(&g_shmem->lock);
		strlcpy(entry->start_error, message.c_str(), sizeof(entry->start_error));
		strlcpy(entry->start_sqlstate, unpack_sql_state(sqlerrcode ? sqlerrcode : ERRCODE_INTERNAL_ERROR),
		        sizeof(entry->start_sqlstate));
		SpinLockRelease(&g_shmem->lock);
		ereport(FATAL, (errmsg("duckdb worker failed to initialize: %s", message.c_str())));
	}
	PopActiveSnapshot();
	CommitTransactionCommand();

	auto &settings = WorkerInternals::SettingsOf(worker);
	g_arena.page_size = (uint32)std::max(*settings.page_size_kb, 64) * 1024;
	g_arena.page_count = (uint32)std::max(*settings.arena_pages, 1);
	g_arena.seg = dsm_create(ARENA_PAGES_OFFSET + (Size)g_arena.page_size * g_arena.page_count, 0);
	dsm_pin_mapping(g_arena.seg);
	auto *arena = (ArenaHeader *)dsm_segment_address(g_arena.seg);
	arena->page_size = g_arena.page_size;
	arena->page_count = g_arena.page_count;
	g_arena.base = (char *)arena + ARENA_PAGES_OFFSET;
	for (uint32 page = g_arena.page_count; page > 0; page--) {
		g_arena.free_pages.push_back(page - 1);
	}
	g_arena.entry = entry;
	pg_atomic_init_u32(&entry->arena_pages, g_arena.page_count);
	pg_atomic_init_u32(&entry->arena_free_pages, g_arena.page_count);
	pg_atomic_init_u64(&entry->page_requests, 0);
	pg_atomic_init_u64(&entry->lent_pages, 0);

	SpinLockAcquire(&g_shmem->lock);
	entry->state = WORKER_RUNNING;
	entry->generation++;
	entry->latch = MyLatch;
	entry->arena_handle = dsm_segment_handle(g_arena.seg);
	SpinLockRelease(&g_shmem->lock);
	elog(LOG, "duckdb worker started for database %u", dboid);

	for (;;) {
		WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 1000, PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);
		CHECK_FOR_INTERRUPTS();
		if (ConfigReloadPending) {
			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);
		}
		for (auto &s : g_sessions) {
			try {
				PumpSession(*s);
			} catch (std::exception &) {
				DetachSession(*s); // a malformed frame ends that session only
			}
		}
		// Restart once the sessions that ended have delivered their error.
		if (g_engine_invalidated && std::all_of(g_sessions.begin(), g_sessions.end(), FramesDelivered)) {
			ereport(FATAL, (errmsg("duckdb worker engine was invalidated, restarting")));
		}
		ReapSessions();
		RollbackEndedTransactions();
		AdmitSessions();
	}
}

} // namespace

/* ------------------------------------------------------------------------
 * Public API
 * ------------------------------------------------------------------------ */

DuckdbWorker::DuckdbWorker(Settings settings) : settings_(settings) {
	g_worker = this;
}

void
DuckdbWorker::Init() {
#if PG_VERSION_NUM >= 150000
	prev_shmem_request_hook = shmem_request_hook;
	shmem_request_hook = ShmemRequest;
#else
	ShmemRequest();
#endif
	prev_shmem_startup_hook = shmem_startup_hook;
	shmem_startup_hook = ShmemStartup;
	RegisterXactCallback(BackendXactCallback, nullptr);
	RegisterSubXactCallback(BackendSubXactCallback, nullptr);
}

duckdb::unique_ptr<RemoteResult>
DuckdbWorker::Dispatch(QueryFrame frame) {
	if (!g_shmem) {
		pg::ThrowWithSqlState(duckdb::ExceptionType::IO, "55000",
		                      "the duckdb worker needs the extension in shared_preload_libraries");
	}
	frame.backend_start = MyStartTimestamp;
	if (frame.in_transaction) {
#if PG_VERSION_NUM >= 170000
		frame.local_transaction_id = MyProc->vxid.lxid;
#else
		frame.local_transaction_id = MyProc->lxid;
#endif
	}
	auto session = duckdb::make_uniq<BackendSession>(*this);
	session->Open(frame);
	return duckdb::unique_ptr<RemoteResult>(session.release());
}

void
DuckdbWorker::Main(Oid database_oid) {
	try {
		WorkerMainLoop(*this, database_oid);
	} catch (std::exception &ex) {
		ereport(FATAL, (errmsg("duckdb worker: %s", duckdb::ErrorData(ex).Message().c_str())));
	}
}

int
DuckdbWorker::WorkerCount() {
	if (!g_shmem) {
		return 0;
	}
	int count = 0;
	SpinLockAcquire(&g_shmem->lock);
	for (auto &entry : g_shmem->entries) {
		count += entry.state != WORKER_EMPTY;
	}
	SpinLockRelease(&g_shmem->lock);
	return count;
}

bool
DuckdbWorker::GetStats(Stats &stats) {
	if (!g_shmem) {
		return false;
	}
	SpinLockAcquire(&g_shmem->lock);
	WorkerEntry *entry = FindEntry(MyDatabaseId);
	bool found = entry && entry->state == WORKER_RUNNING;
	if (found) {
		stats.pid = entry->pid;
		stats.active_sessions = entry->active_sessions;
		stats.total_sessions = entry->total_sessions;
		stats.arena_pages = (int)pg_atomic_read_u32(&entry->arena_pages);
		stats.free_arena_pages = (int)pg_atomic_read_u32(&entry->arena_free_pages);
		stats.page_requests = pg_atomic_read_u64(&entry->page_requests);
		stats.lent_pages = pg_atomic_read_u64(&entry->lent_pages);
	}
	SpinLockRelease(&g_shmem->lock);
	return found;
}

void
DuckdbWorker::ConfigureSession(duckdb::Connection &con, const QueryFrame &frame) {
	for (auto &setting : frame.settings) {
		auto result = con.Query("SET " + setting.first + " = " + setting.second.ToSQLString());
		if (result->HasError()) {
			result->ThrowError();
		}
	}
}

std::vector<std::pair<std::string, duckdb::Value>>
DispatchParameters(ParamListInfo params) {
	std::vector<std::pair<std::string, duckdb::Value>> result;
	const int num_params = params ? params->numParams : 0;
	for (int i = 0; i < num_params; i++) {
		ParamExternData *param;
		ParamExternData workspace;
		if (params->paramFetch != NULL) {
			param = params->paramFetch(params, i + 1, false, &workspace);
		} else {
			param = &params->params[i];
		}
		// A parameter without a resolved type is left out: the query never references it.
		if (!param->isnull && !OidIsValid(param->ptype)) {
			continue;
		}
		duckdb::Value value =
		    param->isnull ? duckdb::Value() : ConvertPostgresParameterToDuckValue(param->value, param->ptype);
		result.emplace_back(std::to_string(i + 1), std::move(value));
	}
	return result;
}

bool
InDuckdbWorker() {
	return g_in_worker;
}

bool
OnWorkerMainThread() {
	return g_in_worker && std::this_thread::get_id() == g_main_thread;
}

bool
HasWorkerSession(duckdb::ClientContext &context) {
	return SessionFor(context) != nullptr;
}

SessionPage::SessionPage(uint64_t session, uint32_t page, char *data, size_t size, bool reserved, bool in_place)
    : session_(session), page_(page), data_(data), size_(size), reserved_(reserved), in_place_(in_place) {
}

SessionPage::~SessionPage() {
	ReturnLentPage(session_, page_, reserved_, in_place_);
}

// Any worker thread: one round trip per session at a time; blocks until the
// backend replies or the session is torn down. The pages are taken once the
// thread holds the session's request slot, so only the request in flight
// holds lent pages that nothing has read yet.
std::string
WorkerSessionRequest(duckdb::ClientContext &context, const std::string &request, uint32_t want_pages,
                     SessionPages *pages) {
	WorkerSession *s = SessionFor(context);
	if (!s) {
		pg::ThrowProtocolError("no duckdb worker session for this connection");
	}
	std::unique_lock<std::mutex> lock(s->mu);
	s->cv.wait(lock, [&] { return s->cancelled || s->rpc == WorkerSession::RPC_NONE; });
	if (s->cancelled) {
		throw duckdb::InterruptException();
	}
	s->rpc = WorkerSession::RPC_ACQUIRING;
	lock.unlock();
	auto release_slot = [&] {
		lock.lock();
		s->rpc = WorkerSession::RPC_NONE;
		lock.unlock();
		s->cv.notify_all();
	};
	SessionPages lent;
	if (pages && want_pages > 0) {
		try {
			lent = AcquireLentPages(*s, std::min(want_pages, MAX_LENT_PAGES));
		} catch (...) {
			release_slot();
			throw;
		}
	}
	std::vector<uint32_t> numbers;
	for (auto &page : lent) {
		numbers.push_back(page->Number());
	}
	std::string frame = EncodeRpcFrame(request, numbers);
	lock.lock();
	if (s->cancelled) {
		lock.unlock();
		release_slot();
		throw duckdb::InterruptException();
	}
	s->rpc = WorkerSession::RPC_PENDING;
	s->rpc_reply.clear();
	s->rpc_pages_used = 0;
	s->outbox_bytes += frame.size();
	s->outbox.push_back(std::move(frame));
	lock.unlock();
	SetLatch(MyLatch);
	lock.lock();
	s->cv.wait(lock, [&] { return s->rpc == WorkerSession::RPC_REPLIED || s->rpc == WorkerSession::RPC_FAILED; });
	bool failed = s->rpc == WorkerSession::RPC_FAILED;
	std::string reply = std::move(s->rpc_reply);
	uint32 pages_used = s->rpc_pages_used;
	s->rpc = WorkerSession::RPC_NONE;
	lock.unlock();
	s->cv.notify_all();
	if (failed) {
		throw duckdb::InterruptException();
	}
	if (pages_used > lent.size()) {
		pg::ThrowProtocolError("the backend wrote more pages than the duckdb worker lent");
	}
	// The pages the backend did not write are free again at once.
	lent.resize(pages_used);
	if (pages) {
		*pages = std::move(lent);
	}
	return reply;
}

} // namespace pgducklake
