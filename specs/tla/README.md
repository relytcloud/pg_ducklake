# TLA+ models of the shared DuckDB worker

Models of three concurrency cores of the per-database DuckDB worker
(`pg_ducklake/src/pgddb/worker/pgddb_worker.cpp`, overview in
`pg_ducklake/include/pgddb/worker/duckdb_worker.hpp`): the handoff of one
dispatched query between a backend and the worker, the worker main thread's
pump, and the page arena that carries rows in both directions. Each action is commented with the code it
stands for. Constants are small enough that every config finishes in minutes;
the largest, `SharedArena.cfg`, has 6.9 million states and takes about a
quarter of an hour.

## What the models do not cover

The models stop at one dispatched query. Everything pg_ducklake builds on top
of a dispatch (`pg_ducklake/src/duckdb_worker.cpp`) is unmodelled and rests on
tests alone:

- the worker's DuckDB transaction that belongs to a PostgreSQL transaction:
  when it opens, the commit that sends DuckLake's metadata writes back to the
  backend, rollback, and the refusal of subtransactions;
- what a failure means beyond one dispatch: which transactions, commits and
  data files survive a lost backend, a worker exit or a crash restart
  (`pg_ducklake/test/e2e/test_worker_failures.py`). `Abort` is a backend that
  exits cleanly; a backend killed by a signal is the `Crash` action, as
  PostgreSQL then restarts every process;
- the one connection the worker keeps per backend, its reuse by consecutive
  queries, the extra connection for a query dispatched while another result
  is still being read, and `ducklake.recycle_ddb()`;
- the DuckLake attach per backend and its replacement after an abort or once
  the backend has exited;
- cursor streaming of PostgreSQL scans: the session and pump models know a
  single request with a single reply (`NeedMeta`/`MetaReturn`), not a cursor
  that lives across many of them or its cleanup when a query is abandoned.
  `SharedArena` models the pages of such requests, not the cursors;
- what a page holds: the row layout, serialized parts of nested or oversized
  rows and their reassembly are covered by tests only. A row over several
  pages fills the lent pages of consecutive requests (backend to worker) or
  takes and frees one result page per part (worker to backend), which the
  arena model sees as ordinary batches and chunks;
- how many pages a request asks for: the code starts a scan with one page and
  doubles up to 8, the model lets every request ask for any number up to
  `MaxLend` (2 or 3 in the configs), so the growth rule carries no guarantee;
- any share of the overflow: the quota is a cap on what the scans of one
  session hold in place, not a reservation. The model proves that a session
  with a consuming backend completes; it says nothing about how long that
  takes or how the overflow is divided between results and scans, and results
  take overflow pages without a cap;
- a request that fails or is cancelled after the backend wrote some of its
  pages: the model's backend either serves a request or the session aborts;
- rows read ahead: pages of a reply that DuckDB has not asked for yet count
  as pinned in the model, which is how the code holds them;
- when DuckDB lets go of rows it references in a page. The arena model lets
  it hold such a page for as long as any thread of the session waits for a
  page, and assumes it lets go once none does: a pipeline that holds the rows
  of one scan while it waits for something other than the arena or the
  result's consumer is outside the model;
- the reclaim of pages that DuckDB still references when a session closes
  (`ReturnLentPage` finding no session): the model's `Abort` takes every page
  back in one step;
- DuckDB itself, engine-wide settings, secrets, and attached databases.

## Run

```sh
JAR=<path>/tla2tools.jar   # https://github.com/tlaplus/tlaplus/releases
cd specs/tla
java -XX:+UseParallelGC -cp "$JAR" tlc2.TLC -config <cfg> -workers auto <spec>.tla
```

Configs without `_bug` in their name must report "No error has been found".
Every `_bug` config flips one constant from the implemented behaviour to a
plausible shortcut and fails in the way its header comment states, so a
regression in the code has a model that fails for the same reason.

## SessionLifecycle.tla: cross-process handoff and cleanup

One worker registry entry, its mailbox ring, dsm segments with their attach
refcounts, a worker with a session capacity, and backends that dispatch, abort
and finish. Faults: backend abort in every phase, clean worker exit (SIGTERM,
FATAL, failed start), hard worker death (postmaster shared-memory reset), and
dsm handle reuse after a segment is destroyed.

| Action | Code |
|---|---|
| `SpawnWorker`, `WorkerStart` | `BackendSession::EnsureWorker`, `WorkerMainLoop` publishing `WORKER_RUNNING` |
| `CreateSeg`, `Post` | `BackendSession::Open`: `dsm_create`, nonce, `Post` |
| `Pick` | `AdmitSessions`: `dsm_attach`, nonce check, `shm_mq_attach` |
| `ThreadBlock`, `ThreadUnblock` | `WorkerSessionRequest` and the backend's `ServeRequest` reply |
| `ThreadDone`, `Reap` | `SessionThreadMain` finishing, `ReapSessions` |
| `WakeOnDetach` | `DetachSession` failing the pending RPC |
| `Finish`, `WorkerLost`, `WorkerGone`, `Abort` | `BackendSession::Fetch` on DONE, `WaitForWorker` liveness check, `Release` from the xact callbacks |
| `ExitBegin`, `ExitInterrupt`, `ExitFinish` | `WorkerExitCallback` and `DrainSessions` |
| `Crash` | postmaster crash restart |

Invariants: the worker only touches segments it is attached to
(`WorkerTouchesOnlyAttached`), capacity is honoured (`CapacityOK`), a posted
session is served at most once even when its dsm handle is reused
(`NoDoubleServe`), two backends never hold one segment (`SingleOwner`), no
session thread outlives its worker (`NoSessionWithoutWorker`), the mailbox is
bounded. Liveness: every dispatch settles (`Settles`) and every segment is
eventually destroyed with no session left (`Quiescent`).

| Config | Expected |
|---|---|
| `SessionLifecycle.cfg` (3 backends, capacity 2, mailbox 2, worker exit) | pass |
| `SessionLifecycle_crash.cfg` (hard worker death, 2 dispatches per backend) | pass |
| `SessionLifecycle_nonce_bug.cfg` (`ValidateNonce = FALSE`) | `NoDoubleServe` violated |
| `SessionLifecycle_abortleak_bug.cfg` (`AbortDetaches = FALSE`) | `Quiescent` violated |
| `SessionLifecycle_exitdrain_bug.cfg` (`ExitDrains = FALSE`) | `NoSessionWithoutWorker` violated |
| `SessionLifecycle_detachwake_bug.cfg` (`DetachWakesSession = FALSE`) | deadlock: a session blocked in an RPC whose backend aborted pins the capacity |

## WorkerPump.tla: the main thread's pump

Inside the worker, one main thread owns every PostgreSQL call. Session threads
queue frames in an outbox; the main thread moves them onto the response ring
with non-blocking sends, hands RPC replies from the request ring to the
waiting thread, interrupts sessions whose backend detached and reaps finished
threads. The latch is explicit: producers set it after queueing work, the
loop resets it before scanning.

| Action | Code |
|---|---|
| `Produce`, `Finish`, `WaitOutbox`, `OutboxRoom` | `PushFrame` and the bounded outbox |
| `NeedMeta`, `MetaReturn` | `WorkerSessionRequest` |
| `Interrupted` | the session thread unwinding after `Interrupt()` |
| `MainWake`, `MainScanEmpty`, `MainSleep` | the `WaitLatch` / `ResetLatch` loop in `WorkerMainLoop` |
| `Send`, `Recv`, `ObserveDetach`, `Reap` | `PumpSession` (RPC replies and `CHUNK_FREE` both arrive on the request ring; an RPC frame may name a lent page), `DetachSession`, `ReapSessions` |
| `Pull`, `Reply`, `FinishDetach`, `Abort` | `BackendSession::ReceiveOne`, `ServeRequest`, `Release` |

Invariants: queues stay bounded, at most one RPC per session is in flight
(`OneMetaInFlight`, which is why replies carry no request id), a reply on the
ring answers the request that was sent (`ReplyMatchesRequest`), nothing
follows the terminal frame (`TerminalIsLast`), the main thread never parks on
one session (`MainNeverBlocked`), and the loop never sleeps with its latch
clear while a session has work (`NoLostWakeup`). Liveness: every session whose
backend keeps pulling is served and reaped whatever the other backends do.

| Config | Expected |
|---|---|
| `WorkerPump.cfg` (2 sessions, both backends fair) | pass |
| `WorkerPump_stall.cfg` (one backend may stop pulling forever) | pass: the other session still completes |
| `WorkerPump_blockingsend_bug.cfg` (`NonBlockingSend = FALSE`) | `FairSessionsExit` violated: a stalled backend starves the other session |
| `WorkerPump_lostwakeup_bug.cfg` (`ResetLatchFirst = FALSE`) | `NoLostWakeup` violated |
| `WorkerPump_metahang_bug.cfg` (`FailMetaOnDetach = FALSE`) | deadlock: a session waits forever for a reply its backend never sends |

## SharedArena.tla: the page arena, in both directions

One arena of pages shared by every session of a worker. Only the worker takes
pages. In one direction a session thread takes a page to write a result
chunk, the backend consumes the chunk and frees the page. In the other a
scanner (a scan of rows the backend produces: a heap table, metadata, inlined
rows) takes the session's request slot, then pages, and lends them to the
backend with a request; the backend writes rows into as many of them as it
has rows for while it serves the request, and the scanner reads them. Each
session has several scanners and a result at once, a stalled backend keeps
its pages forever and never serves a request. Each session owns
`ReservedPages` pages that are never lent to another session; the rest is a
shared overflow, of which the scanners of one session hold at most
`LendQuota` pages to read in place.

The rules for the pages of one request, all applied in one step under the
arena lock:

- it waits only while the session has no free reserved page and the overflow
  is empty, and holds no page while it waits;
- the first page is an overflow page to read in place if one is free and the
  session is below its quota, else a reserved page, else an overflow page;
  the last two are copied out and released as soon as the reply is read;
- further pages come only behind a first page that is read in place, only
  from free overflow, only up to the quota, and are never waited for;
- pages the backend did not write are free again when the reply is read.

| Action | Code |
|---|---|
| `Produce`, `Block`, `Unblock` | `AcquirePage` and the arena condition variable |
| `Pull`, `Done` | `BackendSession::ReceiveOne` on `CHUNK_REF`, `FreeHeldPage` at the top of `Fetch` |
| `ScanBegin` | `WorkerSessionRequest` taking the session's request slot (`RPC_ACQUIRING`) |
| `ScanTake` | `AcquireLentPages` |
| `Serve` | `BackendSession::ReceiveOne` on `RPC` and the extension's `ServeRequest`, which reports the pages it wrote |
| `ScanRead` | `WorkerSessionRequest` dropping the unwritten pages, `BackendCursor::Request`: rows of a page that is not `InPlace()` are copied out and the page released; the others stay referenced by the vectors |
| `Unpin` | the last vector that references the page goes away (`SessionPage::~SessionPage`, `ReturnLentPage`) |
| `BackendFinish`, `Abort` | `Release`, `ReclaimPages` after the thread is joined |

Invariants: every page is free or held by exactly one session
(`PageConservation`), a reserved page is never left referenced by the engine
(`ReserveNeverPinned`), the scanners of a session never hold more than the
quota of overflow pages in place, lent or pinned (`LendBounded`), beyond the
quota a session holds at most the one page of the request in flight
(`OneCopiedOutPage`), and a request holds no page while it waits for one
(`NoHoldAndWait`). Liveness (`FairSessionsComplete`): a session whose backend
keeps consuming and serving always completes, whatever the other backends
hold and however long DuckDB keeps the rows it references. This is the only
fairness the design claims: no session can be starved for good, because its
reserve always comes back to it; the overflow is first come, first served.
The orderings in the code that carry the model's guarantees: the backend
frees the page of a consumed chunk before it waits for the next frame; a
backend only writes a page while it serves the request that lent it, so it
never waits for the arena; the worker copies the rows of a reserved page out
before DuckDB runs on, so a session's reserve always comes back to it by the
backend's doing alone; and the worker reclaims a session's pages only after
the backend freed them or detached (`SessionFinished`), never while the
backend may still read or write one.

| Config | Expected |
|---|---|
| `SharedArena.cfg` (one reserved page per session, two overflow pages, two scanners and a result per session, requests of up to two pages, quota two, one backend may stall forever) | pass |
| `SharedArena_exhausted.cfg` (no overflow page at all: result and two scanners of each session share its single reserved page) | pass |
| `SharedArena_quota.cfg` (requests of up to three pages, quota three, three overflow pages) | pass |
| `SharedArena_noreserve_bug.cfg` (one pooled arena, no reservation) | `FairSessionsComplete` violated: the stalled session's pages starve the other |
| `SharedArena_freeafterwait_bug.cfg` (the backend frees a page only when the next chunk arrives) | `FairSessionsComplete` violated: producer and consumer wait for each other |
| `SharedArena_pinreserve_bug.cfg` (`CopyOutReserved = FALSE`: rows are used in place in a reserved page too) | `FairSessionsComplete` violated: the session thread waits for the page its own scan's rows hold |
| `SharedArena_waitall_bug.cfg` (`AtomicTake = FALSE`: a request waits until it has every page it asked for) | `FairSessionsComplete` violated: the request keeps the reserved page and waits for a page that only its own session's pinned rows could give back |
| `SharedArena_reserveextras_bug.cfg` (`ExtrasFromOverflow = FALSE`: extra pages also come from the reserve) | `FairSessionsComplete` violated: reserved pages lent as extras are read in place and the session waits behind them |
| `SharedArena_unboundedpin_bug.cfg` (`BoundPins = FALSE`, one page per request: every overflow page is read in place) | `LendBounded` violated: one session's scans pin the whole overflow |

## What the models found while the design was written

- Every thread exit must set the worker latch, including a thread that
  unwinds after a failed RPC or after cancellation; the first version of the
  pump only set it when a frame was queued, and the main thread never reaped
  the session (`WorkerPump_metahang_bug` trace, now `SessionThreadMain`).
- A reply the backend writes just before aborting is left unread; the
  invariant has to allow it rather than the code having to drain it.
- Rows the worker uses in place pin their page for as long as DuckDB holds
  them. If that page is the session's reserved one, the session thread can
  wait for it behind its own pipeline (`SharedArena_pinreserve_bug` trace),
  so rows are only left in place in overflow pages.
- Before requests lent several pages, nothing bounded the overflow pages one
  session's scans could pin: a query that keeps the rows of its scans (a hash
  join build, a sort) took every overflow page one request at a time
  (`SharedArena_unboundedpin_bug` trace). No session could deadlock, since
  each still had its reserve, but the others lost reading in place. The quota
  bounds it, and is what makes lending several pages at once harmless.
- A request must take all its pages in one step. Taking them one by one and
  waiting for the rest deadlocks a single session: it holds its reserve while
  it waits for an overflow page its own pipeline pins
  (`SharedArena_waitall_bug` trace).
- Checking the dsm header nonce after `dsm_attach` is what makes handle reuse
  harmless; without it a reused handle serves a session twice.
