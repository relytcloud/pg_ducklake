#include "pgducklake/worker/duckdb_worker.hpp"
#include "pgducklake/guc.hpp"
#include "pgducklake/pg/error_data.hpp"
#include "pgducklake/pg/guards.hpp"
#include "pgducklake/pg/wrappers.hpp"
#include "pgducklake/types/conversion.hpp"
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
#include "tcop/tcopprot.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#if PG_VERSION_NUM >= 180000
#include "storage/waiteventset.h"
#endif
}

namespace pgducklake {

namespace {

constexpr const char *WORKER_NAME = "pg_ducklake duckdb worker"; // shared memory segment name and bgw_type
constexpr int MAX_WORKERS = 16;                                  // databases with a live worker
constexpr int MAILBOX_CAP = 256;                                 // posted sessions a worker has not admitted yet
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
	uint64 options_generation; // bumped by each commit that changed a DuckLake option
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

WorkerShmem *worker_shmem = nullptr;
bool in_worker = false;
std::thread::id main_thread;

// Caller holds worker_shmem->lock.
WorkerEntry *
FindEntry(Oid dboid) {
	for (auto &entry : worker_shmem->entries) {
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

} // namespace

size_t
DuckdbWorkerShmemSize() {
	return sizeof(WorkerShmem);
}

void
DuckdbWorkerShmemInit() {
	bool found;
	worker_shmem = (WorkerShmem *)ShmemInitStruct(WORKER_NAME, sizeof(WorkerShmem), &found);
	if (!found) {
		MemSet(worker_shmem, 0, sizeof(WorkerShmem));
		SpinLockInit(&worker_shmem->lock);
	}
}

/* ------------------------------------------------------------------------
 * Backend side
 * ------------------------------------------------------------------------ */

namespace {

std::vector<RemoteResult *> backend_sessions;
bool backend_exit_hook = false;
uint64_t next_dispatch = 0;

// Arena mappings are shared by this backend's sessions: dsm_attach refuses to
// map a handle twice, and dispatches nest (a function called from a
// dispatched statement dispatches its own queries).
struct ArenaMapping {
	dsm_segment *seg;
	int refs;
};
std::unordered_map<dsm_handle, ArenaMapping> arena_mappings;

// The PostgreSQL calls of a dispatch that can raise an error run under PostgresFunctionGuard.
void
WaitOnLatch(long timeout_ms) {
	WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, timeout_ms, PG_WAIT_EXTENSION);
	ResetLatch(MyLatch);
}

shm_mq_result
SendFrameNowait(shm_mq_handle *mqh, const std::string *frame) {
	return SendNowait(mqh, *frame);
}

// The handle lives in TopMemoryContext: an abort must not free it before Release.
shm_mq_handle *
AttachQueue(shm_mq *mq, dsm_segment *seg) {
	MemoryContext old_context = MemoryContextSwitchTo(TopMemoryContext);
	shm_mq_handle *handle = shm_mq_attach(mq, seg, nullptr);
	MemoryContextSwitchTo(old_context);
	return handle;
}

dsm_segment *
AttachArena(dsm_handle handle) {
	auto it = arena_mappings.find(handle);
	if (it != arena_mappings.end()) {
		it->second.refs++;
		return it->second.seg;
	}
	dsm_segment *seg = PostgresFunctionGuard(dsm_attach, handle);
	if (!seg) {
		return nullptr;
	}
	dsm_pin_mapping(seg);
	arena_mappings[handle] = {seg, 1};
	return seg;
}

void
DetachArena(dsm_handle handle) {
	auto it = arena_mappings.find(handle);
	if (it == arena_mappings.end()) {
		return;
	}
	if (--it->second.refs == 0) {
		dsm_detach(it->second.seg);
		arena_mappings.erase(it);
	}
}

void
BackendExitCallback(int, Datum) {
	ReleaseDispatchedQueries();
}

} // namespace

void
ReleaseDispatchedQueries() {
	for (auto *s : backend_sessions) {
		s->Release();
	}
}

void
EndSubTransactionDispatches(bool committed, SubTransactionId subid, SubTransactionId parent_subid) {
	for (auto *s : backend_sessions) {
		if (s->subxid_ != subid) {
			continue;
		}
		if (committed) {
			s->subxid_ = parent_subid;
		} else {
			s->Release();
		}
	}
}

RemoteResult::RemoteResult() : subxid_(GetCurrentSubTransactionId()), id_(++next_dispatch), dboid_(MyDatabaseId) {
	if (!backend_exit_hook) {
		before_shmem_exit(BackendExitCallback, 0);
		backend_exit_hook = true;
	}
	backend_sessions.push_back(this);
}

RemoteResult::~RemoteResult() {
	Release();
	for (auto it = backend_sessions.begin(); it != backend_sessions.end(); ++it) {
		if (*it == this) {
			backend_sessions.erase(it);
			break;
		}
	}
}

// Detaches both rings and the segment; the worker sees SHM_MQ_DETACHED.
void
RemoteResult::Release() {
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
RemoteResult::EnsureWorker() {
	for (int waited_ms = 0;;) {
		WorkerEntry *entry;
		SpinLockAcquire(&worker_shmem->lock);
		entry = FindEntry(dboid_);
		if (entry && entry->state == WORKER_RUNNING) {
			worker_gen_ = entry->generation;
			arena_handle_ = entry->arena_handle;
			SpinLockRelease(&worker_shmem->lock);
			return;
		}
		if (entry && entry->state == WORKER_STARTING) {
			// A claim whose backend died before any worker took it over is withdrawn.
			bool orphaned = entry->pid == 0 && kill(entry->starter_pid, 0) != 0;
			if (orphaned) {
				entry->state = WORKER_EMPTY;
			}
			SpinLockRelease(&worker_shmem->lock);
			if (orphaned) {
				continue;
			}
			if (waited_ms > SPAWN_TIMEOUT_MS) {
				ThrowWorkerNotStarted(
				    duckdb::StringUtil::Format("duckdb worker for database %u did not start", dboid_));
			}
			CheckInterrupts();
			PostgresFunctionGuard(WaitOnLatch, 10L);
			waited_ms += 10;
			continue;
		}
		for (auto &candidate : worker_shmem->entries) {
			if (candidate.state == WORKER_EMPTY) {
				entry = &candidate;
				break;
			}
		}
		if (!entry) {
			SpinLockRelease(&worker_shmem->lock);
			pg::ThrowWithSqlState(
			    duckdb::ExceptionType::IO, "53400",
			    duckdb::StringUtil::Format("too many databases with a duckdb worker (maximum %d)", MAX_WORKERS));
		}
		MemSet(entry, 0, sizeof(WorkerEntry));
		entry->dboid = dboid_;
		entry->state = WORKER_STARTING;
		entry->starter_pid = MyProcPid;
		entry->claim = ++worker_shmem->next_claim;
		uint32 claim = entry->claim;
		SpinLockRelease(&worker_shmem->lock);

		BackgroundWorker bgw;
		MemSet(&bgw, 0, sizeof(BackgroundWorker));
		bgw.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
		bgw.bgw_start_time = BgWorkerStart_RecoveryFinished;
		bgw.bgw_restart_time = BGW_NEVER_RESTART;
		snprintf(bgw.bgw_library_name, BGW_MAXLEN, "pg_ducklake");
		snprintf(bgw.bgw_function_name, BGW_MAXLEN, "pgducklake_duckdb_worker_main");
		snprintf(bgw.bgw_name, BGW_MAXLEN, "%s (db %u)", WORKER_NAME, dboid_);
		snprintf(bgw.bgw_type, BGW_MAXLEN, "%s", WORKER_NAME);
		bgw.bgw_main_arg = ObjectIdGetDatum(dboid_);
		memcpy(bgw.bgw_extra, &claim, sizeof(claim)); // the worker must find this claim
		bgw.bgw_notify_pid = MyProcPid;

		BackgroundWorkerHandle *handle;
		bool registered = RegisterDynamicBackgroundWorker(&bgw, &handle);
		if (!registered) {
			SpinLockAcquire(&worker_shmem->lock);
			if (entry->state == WORKER_STARTING && entry->starter_pid == MyProcPid) {
				entry->state = WORKER_EMPTY;
			}
			SpinLockRelease(&worker_shmem->lock);
			pg::ThrowWithSqlState(duckdb::ExceptionType::IO, "53400",
			                      "could not register the duckdb worker; consider raising max_worker_processes");
		}

		for (int spawn_ms = 0;; spawn_ms += 10) {
			pid_t pid;
			BgwHandleStatus status = GetBackgroundWorkerPid(handle, &pid);
			SpinLockAcquire(&worker_shmem->lock);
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
			SpinLockRelease(&worker_shmem->lock);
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
				SpinLockAcquire(&worker_shmem->lock);
				if (entry->state == WORKER_STARTING && entry->starter_pid == MyProcPid) {
					entry->state = WORKER_EMPTY;
				}
				SpinLockRelease(&worker_shmem->lock);
				ThrowWorkerNotStarted(
				    duckdb::StringUtil::Format("duckdb worker for database %u did not start", dboid_));
			}
			CheckInterrupts();
			PostgresFunctionGuard(WaitOnLatch, 10L);
		}
	}
}

// Posts {handle, nonce} on the worker's mailbox and wakes it.
void
RemoteResult::Post() {
	auto *hdr = (SessionHeader *)dsm_segment_address(seg_);
	for (;;) {
		Latch *latch = nullptr;
		SpinLockAcquire(&worker_shmem->lock);
		WorkerEntry *entry = FindEntry(dboid_);
		bool gone = !entry || entry->state != WORKER_RUNNING || entry->generation != worker_gen_;
		if (!gone && entry->mailbox_count < MAILBOX_CAP) {
			uint32 slot = (entry->mailbox_head + entry->mailbox_count) % MAILBOX_CAP;
			entry->mailbox[slot].handle = dsm_segment_handle(seg_);
			entry->mailbox[slot].nonce = hdr->nonce;
			entry->mailbox_count++;
			latch = entry->latch;
		}
		SpinLockRelease(&worker_shmem->lock);
		if (gone) {
			ThrowWorkerExited(false);
		}
		if (latch) {
			SetLatch(latch);
			posted_ = true;
			return;
		}
		CheckInterrupts();
		PostgresFunctionGuard(WaitOnLatch, 10L);
	}
}

void
RemoteResult::CheckInterrupts() {
	// Callers may hold cancel interrupts off, like the CustomScan node does.
	if (pg::QueryInterruptPending(true)) {
		Release();
		ThrowQueryInterrupt("DuckdbWorker");
	}
}

bool
RemoteResult::WorkerAttached() {
	return shm_mq_get_sender(resp_mq_) != nullptr;
}

// Sends a frame on the request ring, waiting for room.
void
RemoteResult::Send(const std::string &frame) {
	for (;;) {
		shm_mq_result res = PostgresFunctionGuard(SendFrameNowait, req_, &frame);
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
RemoteResult::WaitForWorker() {
	CheckInterrupts();
	SpinLockAcquire(&worker_shmem->lock);
	WorkerEntry *entry = FindEntry(dboid_);
	bool gone = !entry || entry->state != WORKER_RUNNING || entry->generation != worker_gen_;
	SpinLockRelease(&worker_shmem->lock);
	if (gone) {
		ThrowWorkerExited(WorkerAttached());
	}
	PostgresFunctionGuard(WaitOnLatch, 1000L);
}

// TODO: one segment per backend, reused across statements, instead of one per dispatch.
void
RemoteResult::Open(QueryFrame &frame) {
	EnsureWorker();

	seg_ = PostgresFunctionGuard(dsm_create, SEGMENT_SIZE, 0);
	dsm_pin_mapping(seg_);
	char *base = (char *)dsm_segment_address(seg_);
	auto *hdr = (SessionHeader *)base;
	SpinLockAcquire(&worker_shmem->lock);
	hdr->nonce = ++worker_shmem->next_nonce;
	SpinLockRelease(&worker_shmem->lock);
	hdr->backend_pid = MyProcPid;
	req_mq_ = shm_mq_create(base + REQUEST_OFFSET, REQUEST_RING);
	shm_mq_set_sender(req_mq_, MyProc);
	resp_mq_ = shm_mq_create(base + RESPONSE_OFFSET, RESPONSE_RING);
	shm_mq_set_receiver(resp_mq_, MyProc);
	req_ = PostgresFunctionGuard(AttachQueue, req_mq_, seg_);
	resp_ = PostgresFunctionGuard(AttachQueue, resp_mq_, seg_);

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
RemoteResult::End(bool in_statement) {
	if (ended_) {
		return;
	}
	ended_ = true;
	DispatchEnded(id_, in_statement);
}

void
RemoteResult::FreeHeldPage() {
	if (held_page_ == NO_ARENA_PAGE || released_) {
		return;
	}
	uint32 page = held_page_;
	held_page_ = NO_ARENA_PAGE;
	FreePage(page);
}

void
RemoteResult::FreePage(uint32 page) {
	std::string frame = EncodeChunkFreeFrame(page);
	for (;;) {
		shm_mq_result res = PostgresFunctionGuard(SendFrameNowait, req_, &frame);
		if (res == SHM_MQ_SUCCESS || res == SHM_MQ_DETACHED) {
			return; // a closed session has reclaimed its pages already
		}
		WaitForWorker();
	}
}

char *
RemoteResult::PageAddress(uint32 page) {
	if (page >= arena_page_count_) {
		pg::ThrowProtocolError("duckdb worker referenced an invalid arena page");
	}
	return arena_base_ + (size_t)page * arena_page_size_;
}

duckdb::unique_ptr<duckdb::DataChunk>
RemoteResult::ReceiveOne(bool &received) {
	Size len;
	void *data;
	received = false;
	if (released_) {
		pg::ThrowProtocolError("duckdb worker session was closed with its transaction");
	}
	shm_mq_result res = PostgresFunctionGuard(shm_mq_receive, resp_, &len, &data, true);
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
		std::string reply = ServeRequest(id_, request, addresses, arena_page_size_, pages_used);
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
RemoteResult::Schema() {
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
RemoteResult::Fetch() {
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
	duckdb::shared_ptr<duckdb::Connection> con; // guarded by transactions_mu once started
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

	// Arena pages, guarded by worker_arena.mu.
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
// bounded part of the overflow. src/worker/specs/SharedArena.tla models these rules.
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
} worker_arena;

// Caller holds worker_arena.mu.
void
PublishFreePages() {
	pg_atomic_write_u32(&worker_arena.entry->arena_free_pages, (uint32)worker_arena.free_pages.size());
}

// Free pages that are promised to no session, admitted or not. Caller holds worker_arena.mu.
uint32
FreeOverflow() {
	size_t promised = (size_t)worker_arena.reserved_outstanding + worker_arena.unadmitted;
	return worker_arena.free_pages.size() > promised ? (uint32)(worker_arena.free_pages.size() - promised) : 0;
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

std::vector<std::unique_ptr<WorkerSession>> worker_sessions;
std::mutex transactions_mu;
std::condition_variable transactions_cv;
std::unordered_map<int, BackendTransaction> backend_transactions; // by backend pid
std::unordered_map<int, BackendConnection> backend_connections;   // by backend pid; guarded by transactions_mu
std::mutex ctx_mutex;
// The last entry answers: sessions of one transaction share a connection.
std::unordered_map<duckdb::ClientContext *, std::vector<WorkerSession *>> ctx_sessions;
duckdb::DuckDB *worker_db = nullptr;
Oid worker_dboid = InvalidOid;
std::atomic<bool> engine_invalidated {false};

WorkerSession *
SessionFor(duckdb::ClientContext &context) {
	std::lock_guard<std::mutex> lock(ctx_mutex);
	auto it = ctx_sessions.find(&context);
	return it == ctx_sessions.end() ? nullptr : it->second.back();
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
	std::unique_lock<std::mutex> lock(transactions_mu);
	for (;;) {
		auto it = backend_transactions.find(s.backend_pid);
		if (it != backend_transactions.end()) {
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
				backend_transactions.erase(it);
				continue;
			}
		} else {
			auto kept = backend_connections.find(s.backend_pid);
			// A cancelled runner is about to let go of the connection.
			if (kept == backend_connections.end() || !kept->second.runner || !kept->second.runner->cancelled) {
				break;
			}
		}
		transactions_cv.wait(lock);
		if (s.cancelled) {
			throw duckdb::InterruptException();
		}
	}
	auto &kept = backend_connections[s.backend_pid];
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
	backend_transactions[s.backend_pid] = {frame.backend_start, frame.local_transaction_id, s.con, 1, nullptr};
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
	std::lock_guard<std::mutex> lock(transactions_mu);
	if (s.on_backend_connection) {
		auto kept = backend_connections.find(s.backend_pid);
		if (kept != backend_connections.end() && kept->second.runner == &s) {
			kept->second.runner = nullptr;
		}
	}
	if (s.in_transaction) {
		auto it = backend_transactions.find(s.backend_pid);
		auto &transaction = it->second;
		if (transaction.runner == &s) {
			transaction.runner = nullptr;
		}
		if (--transaction.users == 0 && !transaction.con->context->transaction.HasActiveTransaction()) {
			backend_transactions.erase(it);
		}
	}
	transactions_cv.notify_all();
}

// Main thread: roll back the transactions whose backend transaction is gone
// and drop the connections of backends that exited.
void
RollbackEndedTransactions() {
	std::lock_guard<std::mutex> lock(transactions_mu);
	static TimestampTz last_sweep = 0;
	TimestampTz now = GetCurrentTimestamp();
	if (TimestampDifferenceExceeds(last_sweep, now, 1000)) {
		last_sweep = now;
		for (auto it = backend_connections.begin(); it != backend_connections.end();) {
			if (it->second.runner || BackendPidGetProc(it->first)) {
				++it;
			} else {
				it = backend_connections.erase(it);
			}
		}
	}
	for (auto it = backend_transactions.begin(); it != backend_transactions.end();) {
		auto &transaction = it->second;
		PGPROC *proc = transaction.users == 0 ? BackendPidGetProc(it->first) : nullptr;
		if (transaction.users > 0 || (proc && LocalTransactionIdOf(proc) == transaction.local_transaction_id)) {
			++it;
			continue;
		}
		RollbackTransaction(transaction);
		it = backend_transactions.erase(it);
	}
}

// Session thread: a reserved page if the session has credit left, else an
// overflow page beyond what other sessions are promised.
uint32
AcquirePage(WorkerSession &s) {
	std::unique_lock<std::mutex> lock(worker_arena.mu);
	worker_arena.cv.wait(lock, [&] { return s.cancelled || s.credit > 0 || OverflowAvailable(); });
	if (s.cancelled) {
		throw duckdb::InterruptException();
	}
	uint32 page = worker_arena.free_pages.back();
	worker_arena.free_pages.pop_back();
	if (s.credit > 0) {
		s.credit--;
		worker_arena.reserved_outstanding--;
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
	std::unique_lock<std::mutex> lock(worker_arena.mu);
	worker_arena.cv.wait(lock, [&] { return s.cancelled || s.credit > 0 || OverflowAvailable(); });
	if (s.cancelled) {
		throw duckdb::InterruptException();
	}
	uint32 overflow = FreeOverflow();
	bool in_place = overflow > 0 && s.lent_in_place < worker_arena.lend_quota;
	bool reserved = !in_place && s.credit > 0;
	uint32 count = 1;
	if (in_place) {
		count = std::min({want, overflow, worker_arena.lend_quota - s.lent_in_place});
		s.lent_in_place += count;
	}
	if (reserved) {
		s.credit--;
		worker_arena.reserved_outstanding--;
	}
	SessionPages pages;
	for (uint32 i = 0; i < count; i++) {
		uint32 page = worker_arena.free_pages.back();
		worker_arena.free_pages.pop_back();
		s.lent.push_back(page);
		pages.push_back(duckdb::make_shared_ptr<SessionPage>(s.serial, page,
		                                                     worker_arena.base + (size_t)page * worker_arena.page_size,
		                                                     worker_arena.page_size, reserved, in_place));
	}
	pg_atomic_fetch_add_u64(&worker_arena.entry->page_requests, 1);
	pg_atomic_fetch_add_u64(&worker_arena.entry->lent_pages, count);
	PublishFreePages();
	return pages;
}

// Any thread, also after the session closed: its pages went back then.
void
ReturnLentPage(uint64 serial, uint32 page, bool reserved, bool in_place) {
	std::lock_guard<std::mutex> lock(worker_arena.mu);
	auto entry = worker_arena.sessions.find(serial);
	if (entry == worker_arena.sessions.end()) {
		return;
	}
	auto &s = *entry->second;
	auto lent = std::find(s.lent.begin(), s.lent.end(), page);
	if (lent == s.lent.end()) {
		return;
	}
	s.lent.erase(lent);
	worker_arena.free_pages.push_back(page);
	if (reserved) {
		s.credit++;
		worker_arena.reserved_outstanding++;
	}
	if (in_place) {
		s.lent_in_place--;
	}
	PublishFreePages();
	worker_arena.cv.notify_all();
}

// Session thread: the page is written and about to be referenced by a frame.
void
PublishPage(WorkerSession &s, uint32 page) {
	std::lock_guard<std::mutex> lock(worker_arena.mu);
	s.writing.erase(std::find(s.writing.begin(), s.writing.end(), page));
	s.held.push_back(page);
}

// Main thread: the backend is done with one of the session's pages.
void
FreePage(WorkerSession &s, uint32 page) {
	std::lock_guard<std::mutex> lock(worker_arena.mu);
	auto it = std::find(s.held.begin(), s.held.end(), page);
	if (it == s.held.end()) {
		return;
	}
	s.held.erase(it);
	worker_arena.free_pages.push_back(page);
	if (s.overflow_held > 0) {
		s.overflow_held--;
	} else {
		s.credit++;
		worker_arena.reserved_outstanding++;
	}
	PublishFreePages();
	worker_arena.cv.notify_all();
}

// Main thread, after the session thread exited: everything goes back.
void
ReclaimPages(WorkerSession &s) {
	std::lock_guard<std::mutex> lock(worker_arena.mu);
	for (uint32 page : s.held) {
		worker_arena.free_pages.push_back(page);
	}
	for (uint32 page : s.writing) {
		worker_arena.free_pages.push_back(page);
	}
	for (uint32 page : s.lent) {
		worker_arena.free_pages.push_back(page);
	}
	s.held.clear();
	s.writing.clear();
	s.lent.clear();
	s.lent_in_place = 0;
	worker_arena.sessions.erase(s.serial);
	worker_arena.reserved_outstanding -= s.credit;
	s.credit = 0;
	s.overflow_held = 0;
	PublishFreePages();
	worker_arena.cv.notify_all();
}

// Main thread: promise `count` pages to a session about to be admitted.
bool
ReservePages(uint32 count) {
	std::lock_guard<std::mutex> lock(worker_arena.mu);
	if (worker_arena.free_pages.size() - worker_arena.reserved_outstanding < count) {
		return false;
	}
	worker_arena.reserved_outstanding += count;
	return true;
}

// Main thread: keep `unadmitted` pages out of the overflow for future
// admissions, and let the scans of one session read `lend_quota` overflow
// pages in place.
void
SetAdmissionLimits(uint32 unadmitted, uint32 lend_quota) {
	std::lock_guard<std::mutex> lock(worker_arena.mu);
	worker_arena.unadmitted = unadmitted;
	worker_arena.lend_quota = lend_quota;
	worker_arena.cv.notify_all();
}

void
UnreservePages(uint32 count) {
	std::lock_guard<std::mutex> lock(worker_arena.mu);
	worker_arena.reserved_outstanding -= count;
	worker_arena.cv.notify_all();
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
			RewriteText(s.frame, text);
			chunk.data[col].SetValue(row, duckdb::Value(text));
		}
	}
}

// Returns the frames that end the session; the caller sends them once the
// connection is released, so the backend's next query finds it free.
std::vector<std::string>
RunSessionQuery(WorkerSession &s) {
	auto &con = *s.con;
	ConfigureSession(con, s.frame);
	if (s.in_transaction) {
		std::lock_guard<std::mutex> lock(transactions_mu);
		backend_transactions.find(s.backend_pid)->second.runner = &s;
	}

	// Of several statements, the last one produces the session's result.
	auto statements = con.ExtractStatements(s.frame.sql);
	for (auto &statement : statements) {
		VetStatement(con, s.frame, *statement);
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
	// The parameter values give the result the types the prepare could not infer.
	bool untyped = std::any_of(schema.types.begin(), schema.types.end(), [](const duckdb::LogicalType &type) {
		return type.id() == duckdb::LogicalTypeId::UNKNOWN;
	});
	if (untyped && submitted->MetadataAvailable()) {
		schema.types = submitted->GetTypes();
		schema.names.clear();
		for (auto &name : submitted->GetNames()) {
			schema.names.push_back(name.GetIdentifierName());
		}
	}
	PushFrame(s, EncodeSchemaFrame(schema));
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
			writer.WriteNext(worker_arena.base + (size_t)page * worker_arena.page_size, worker_arena.page_size);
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
			std::lock_guard<std::mutex> lock(ctx_mutex);
			ctx_sessions[context].push_back(s);
		}
		last_frames = RunSessionQuery(*s);
	} catch (std::exception &ex) {
		duckdb::ErrorData error(ex);
		std::string message = error.RawMessage().empty() ? error.Message() : error.RawMessage();
		RewriteText(s->frame, message);
		last_frames = {EncodeErrorFrame(ErrorWithMessage(error, message))};
	}
	if (duckdb::ValidChecker::IsInvalidated(*worker_db->instance)) {
		engine_invalidated = true;
	}
	if (context) {
		std::lock_guard<std::mutex> lock(ctx_mutex);
		auto &sessions = ctx_sessions[context];
		sessions.erase(std::find(sessions.begin(), sessions.end(), s));
		if (sessions.empty()) {
			ctx_sessions.erase(context);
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
	ThreadSignalBlockGuard guard;
	s.thread = std::thread(SessionThreadMain, &s);
	s.started = true;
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
		std::lock_guard<std::mutex> lock(worker_arena.mu);
	}
	worker_arena.cv.notify_all();
	if (s.started) {
		// The connection may be running another session's query by now.
		std::lock_guard<std::mutex> lock(transactions_mu);
		bool runs = true;
		if (s.in_transaction) {
			auto it = backend_transactions.find(s.backend_pid);
			runs = it != backend_transactions.end() && it->second.runner == &s;
		} else if (s.on_backend_connection) {
			auto it = backend_connections.find(s.backend_pid);
			runs = it != backend_connections.end() && it->second.runner == &s;
		}
		if (runs) {
			s.con->Interrupt();
		}
		transactions_cv.notify_all();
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
	std::lock_guard<std::mutex> lock(worker_arena.mu);
	return s.held.empty() && s.writing.empty();
}

// The session's reservation is its credit from now on.
void
RegisterSessionPages(WorkerSession &s, uint32 reserved) {
	std::lock_guard<std::mutex> lock(worker_arena.mu);
	s.serial = ++worker_arena.next_serial;
	s.credit = reserved;
	worker_arena.sessions[s.serial] = &s;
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
	for (auto it = worker_sessions.begin(); it != worker_sessions.end();) {
		if (SessionFinished(**it)) {
			CloseSession(**it);
			it = worker_sessions.erase(it);
			SpinLockAcquire(&worker_shmem->lock);
			WorkerEntry *entry = FindEntry(worker_dboid);
			if (entry && entry->pid == MyProcPid) {
				entry->active_sessions--;
			}
			SpinLockRelease(&worker_shmem->lock);
		} else {
			++it;
		}
	}
}

bool
PopMailbox(MailboxEntry &out) {
	SpinLockAcquire(&worker_shmem->lock);
	WorkerEntry *entry = FindEntry(worker_dboid);
	bool found = entry && entry->pid == MyProcPid && entry->mailbox_count > 0;
	if (found) {
		out = entry->mailbox[entry->mailbox_head];
		entry->mailbox_head = (entry->mailbox_head + 1) % MAILBOX_CAP;
		entry->mailbox_count--;
		entry->active_sessions++;
		entry->total_sessions++;
	}
	SpinLockRelease(&worker_shmem->lock);
	return found;
}

void
UndoAdmission() {
	SpinLockAcquire(&worker_shmem->lock);
	WorkerEntry *entry = FindEntry(worker_dboid);
	if (entry && entry->pid == MyProcPid) {
		entry->active_sessions--;
		entry->total_sessions--;
	}
	SpinLockRelease(&worker_shmem->lock);
}

// Admits posted sessions while below capacity and while the arena can
// reserve their pages: attach, validate, connect.
void
AdmitSessions() {
	for (;;) {
		uint32 max_sessions = (uint32)std::max(max_worker_sessions, 1);
		uint32 reserved = std::min((uint32)std::max(worker_reserved_pages, 1), worker_arena.page_count);
		uint32 admitted = (uint32)worker_sessions.size();
		// An equal part of the overflow for each session the worker can serve.
		uint64 promised = (uint64)max_sessions * reserved;
		uint32 overflow = worker_arena.page_count > promised ? (uint32)(worker_arena.page_count - promised) : 0;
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
		BeforeWorkerSession();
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
			session->con = duckdb::make_shared_ptr<duckdb::Connection>(*worker_db);
		} catch (std::exception &) {
			shm_mq_detach(session->req);
			shm_mq_detach(session->resp);
			dsm_detach(seg);
			UndoAdmission();
			UnreservePages(reserved);
			continue;
		}
		RegisterSessionPages(*session, reserved);
		worker_sessions.push_back(std::move(session));
		// Its QUERY frame may have arrived before we attached, when no latch could be set.
		SetLatch(MyLatch);
	}
}

// Exit path: interrupt every session, join its thread, detach everything.
void
DrainSessions() {
	for (auto &s : worker_sessions) {
		DetachSession(*s);
	}
	for (auto &s : worker_sessions) {
		CloseSession(*s);
	}
	worker_sessions.clear();
}

void
WorkerExitCallback(int, Datum) {
	DrainSessions();
	backend_transactions.clear();
	backend_connections.clear();
	SpinLockAcquire(&worker_shmem->lock);
	WorkerEntry *entry = FindEntry(worker_dboid);
	if (entry && entry->pid == MyProcPid) {
		entry->state = WORKER_EMPTY;
		entry->pid = 0;
		entry->latch = nullptr;
		entry->active_sessions = 0;
	}
	SpinLockRelease(&worker_shmem->lock);
}

void
WorkerMainLoop(Oid dboid) {
	in_worker = true;
	main_thread = std::this_thread::get_id();
	worker_dboid = dboid;

	uint32 claim;
	memcpy(&claim, MyBgworkerEntry->bgw_extra, sizeof(claim));
	SpinLockAcquire(&worker_shmem->lock);
	WorkerEntry *entry = FindEntry(dboid);
	bool claimed = entry && entry->state == WORKER_STARTING && entry->claim == claim;
	if (claimed) {
		entry->pid = MyProcPid;
	}
	SpinLockRelease(&worker_shmem->lock);
	if (!claimed) {
		proc_exit(0); // the spawn timed out and was withdrawn
	}
	before_shmem_exit(WorkerExitCallback, 0);

	BackgroundWorkerInitializeConnectionByOid(dboid, InvalidOid, 0);

	StartTransactionCommand();
	PushActiveSnapshot(GetTransactionSnapshot());
	try {
		worker_db = &PrimeWorkerEngine();
	} catch (std::exception &ex) {
		duckdb::ErrorData error(ex);
		auto message = error.Message();
		int sqlerrcode = pg::GetErrorFields(error).sqlerrcode;
		SpinLockAcquire(&worker_shmem->lock);
		strlcpy(entry->start_error, message.c_str(), sizeof(entry->start_error));
		strlcpy(entry->start_sqlstate, unpack_sql_state(sqlerrcode ? sqlerrcode : ERRCODE_INTERNAL_ERROR),
		        sizeof(entry->start_sqlstate));
		SpinLockRelease(&worker_shmem->lock);
		ereport(FATAL, (errmsg("duckdb worker failed to initialize: %s", message.c_str())));
	}
	PopActiveSnapshot();
	CommitTransactionCommand();

	worker_arena.page_size = (uint32)std::max(worker_page_size, 64) * 1024;
	worker_arena.page_count = (uint32)std::max(worker_arena_pages, 1);
	worker_arena.seg = dsm_create(ARENA_PAGES_OFFSET + (Size)worker_arena.page_size * worker_arena.page_count, 0);
	dsm_pin_mapping(worker_arena.seg);
	auto *arena = (ArenaHeader *)dsm_segment_address(worker_arena.seg);
	arena->page_size = worker_arena.page_size;
	arena->page_count = worker_arena.page_count;
	worker_arena.base = (char *)arena + ARENA_PAGES_OFFSET;
	for (uint32 page = worker_arena.page_count; page > 0; page--) {
		worker_arena.free_pages.push_back(page - 1);
	}
	worker_arena.entry = entry;
	pg_atomic_init_u32(&entry->arena_pages, worker_arena.page_count);
	pg_atomic_init_u32(&entry->arena_free_pages, worker_arena.page_count);
	pg_atomic_init_u64(&entry->page_requests, 0);
	pg_atomic_init_u64(&entry->lent_pages, 0);

	SpinLockAcquire(&worker_shmem->lock);
	entry->state = WORKER_RUNNING;
	entry->generation++;
	entry->latch = MyLatch;
	entry->arena_handle = dsm_segment_handle(worker_arena.seg);
	SpinLockRelease(&worker_shmem->lock);
	elog(LOG, "duckdb worker started for database %u", dboid);

	for (;;) {
		WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 1000, PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);
		CHECK_FOR_INTERRUPTS();
		if (ConfigReloadPending) {
			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);
		}
		for (auto &s : worker_sessions) {
			try {
				PumpSession(*s);
			} catch (std::exception &) {
				DetachSession(*s); // a malformed frame ends that session only
			}
		}
		// Restart once the sessions that ended have delivered their error.
		if (engine_invalidated && std::all_of(worker_sessions.begin(), worker_sessions.end(), FramesDelivered)) {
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

duckdb::unique_ptr<RemoteResult>
DispatchQuery(QueryFrame frame) {
	if (!worker_shmem) {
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
	duckdb::unique_ptr<RemoteResult> session(new RemoteResult());
	session->Open(frame);
	return session;
}

int
WorkerCount() {
	if (!worker_shmem) {
		return 0;
	}
	int count = 0;
	SpinLockAcquire(&worker_shmem->lock);
	for (auto &entry : worker_shmem->entries) {
		count += entry.state != WORKER_EMPTY;
	}
	SpinLockRelease(&worker_shmem->lock);
	return count;
}

bool
GetWorkerStats(WorkerStats &stats) {
	if (!worker_shmem) {
		return false;
	}
	SpinLockAcquire(&worker_shmem->lock);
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
	SpinLockRelease(&worker_shmem->lock);
	return found;
}

uint64_t
OptionsGeneration(bool bump) {
	if (!worker_shmem) {
		return 0;
	}
	SpinLockAcquire(&worker_shmem->lock);
	WorkerEntry *entry = FindEntry(MyDatabaseId);
	uint64_t generation = entry ? (entry->options_generation += bump) : 0;
	SpinLockRelease(&worker_shmem->lock);
	return generation;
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
	return in_worker;
}

bool
OnWorkerMainThread() {
	return in_worker && std::this_thread::get_id() == main_thread;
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

extern "C" {

PGDLLEXPORT void
pgducklake_duckdb_worker_main(Datum main_arg) {
	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, die);
	// A cancel belongs to a statement, and those are cancelled through their backends.
#if PG_VERSION_NUM >= 190000
	pqsignal(SIGINT, PG_SIG_IGN);
#else
	pqsignal(SIGINT, SIG_IGN);
#endif
	BackgroundWorkerUnblockSignals();

	// The loop connects to the database itself and never returns.
	try {
		pgducklake::WorkerMainLoop(DatumGetObjectId(main_arg));
	} catch (std::exception &ex) {
		ereport(FATAL, (errmsg("duckdb worker: %s", duckdb::ErrorData(ex).Message().c_str())));
	}
}

} // extern "C"
