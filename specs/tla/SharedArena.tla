----------------------------- MODULE SharedArena -----------------------------
(***************************************************************************)
(* One page arena shared by every session of a worker, used in both        *)
(* directions.  A session thread takes a page to write a result chunk, the *)
(* backend consumes the chunk and frees the page.  A scanner (a scan of    *)
(* rows that the backend produces) takes a page, lends it to the backend   *)
(* with a request, the backend writes rows into it while it serves the     *)
(* request, and the scanner reads them.  Only the worker takes pages.      *)
(* Every admitted session owns its reserved pages; the rest of the arena   *)
(* is a shared overflow, so the arena bounds memory and throttles sessions *)
(* that outrun their backends without letting one stalled backend starve   *)
(* the others.  A page read by a scanner may stay referenced by the engine *)
(* (pinned) only if it came from the overflow; one from the reserve is     *)
(* copied out and goes back at once.                                       *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
  Sessions,          \* sessions served by one worker
  ReservedPages,     \* pages reserved for each session
  SharedPages,       \* overflow pages beyond the reserved ones
  Chunks,            \* chunks each session produces
  Scanners,          \* scans of backend rows in each session
  Batches,           \* pages of rows each scanner reads from the backend
  FairBackends,      \* backends that keep consuming; the others may stall forever
  \* Bug switches.  TRUE is the proposed behaviour.
  ReservePerSession, \* a session's reserved pages are never lent to another session
  FreeBeforeWait,    \* the backend frees a consumed page before waiting for the next chunk
  CopyOutReserved    \* rows read from a reserved page are copied out; the page is never pinned

VARIABLES
  tstate,     \* session thread: running | waitpage | done
  left,       \* chunks still to produce
  inflight,   \* chunks written and not yet consumed
  privFree,   \* free reserved pages of the session (0 without reservation)
  privHeld,   \* reserved pages the session holds
  pool,       \* free overflow pages
  sharedHeld, \* overflow pages the session holds
  bstate,     \* backend: pull | consuming | finished | detached
  bheld,      \* the backend sits on a consumed page it has not freed yet
  sstate,     \* scanner: idle | haspage | lent | written | pinned | done
  sleft,      \* pages the scanner still has to read
  spage,      \* where the scanner's page came from: none | reserve | overflow
  rpc         \* the scanner whose request the backend has not answered, or NoRpc

result == <<tstate, left, inflight, privHeld, sharedHeld, bheld>>
scan == <<sstate, sleft, spage, rpc>>
vars == <<tstate, left, inflight, privFree, privHeld, pool, sharedHeld, bstate, bheld, sstate, sleft, spage, rpc>>

NoRpc == "none"

TotalPages == Cardinality(Sessions) * ReservedPages + SharedPages

TypeOK ==
  /\ tstate \in [Sessions -> {"running", "waitpage", "done"}]
  /\ left \in [Sessions -> 0..Chunks]
  /\ inflight \in [Sessions -> 0..Chunks]
  /\ privFree \in [Sessions -> 0..ReservedPages]
  /\ privHeld \in [Sessions -> 0..ReservedPages]
  /\ pool \in 0..TotalPages
  /\ sharedHeld \in [Sessions -> 0..TotalPages]
  /\ bstate \in [Sessions -> {"pull", "consuming", "finished", "detached"}]
  /\ bheld \in [Sessions -> BOOLEAN]
  /\ sstate \in [Sessions -> [Scanners -> {"idle", "haspage", "lent", "written", "pinned", "done"}]]
  /\ sleft \in [Sessions -> [Scanners -> 0..Batches]]
  /\ spage \in [Sessions -> [Scanners -> {"none", "reserve", "overflow"}]]
  /\ rpc \in [Sessions -> Scanners \cup {NoRpc}]

Init ==
  /\ tstate = [s \in Sessions |-> "running"]
  /\ left = [s \in Sessions |-> Chunks]
  /\ inflight = [s \in Sessions |-> 0]
  /\ privFree = [s \in Sessions |-> IF ReservePerSession THEN ReservedPages ELSE 0]
  /\ privHeld = [s \in Sessions |-> 0]
  /\ pool = IF ReservePerSession THEN SharedPages ELSE TotalPages
  /\ sharedHeld = [s \in Sessions |-> 0]
  /\ bstate = [s \in Sessions |-> "pull"]
  /\ bheld = [s \in Sessions |-> FALSE]
  /\ sstate = [s \in Sessions |-> [c \in Scanners |-> "idle"]]
  /\ sleft = [s \in Sessions |-> [c \in Scanners |-> Batches]]
  /\ spage = [s \in Sessions |-> [c \in Scanners |-> "none"]]
  /\ rpc = [s \in Sessions |-> NoRpc]

CanTake(s) == privFree[s] > 0 \/ pool > 0

\* Some thread of the session wants a page and finds none.
SessionWaits(s) ==
  \/ tstate[s] = "waitpage"
  \/ \E c \in Scanners : sstate[s][c] = "idle" /\ sleft[s][c] > 0 /\ ~CanTake(s)

-----------------------------------------------------------------------------
(* Session thread *)

\* Take a page (a reserved one first), write the chunk, queue its reference.
Produce(s) ==
  /\ tstate[s] = "running" /\ left[s] > 0 /\ CanTake(s)
  /\ IF privFree[s] > 0
       THEN /\ privFree' = [privFree EXCEPT ![s] = @ - 1]
            /\ privHeld' = [privHeld EXCEPT ![s] = @ + 1]
            /\ UNCHANGED <<pool, sharedHeld>>
       ELSE /\ pool' = pool - 1
            /\ sharedHeld' = [sharedHeld EXCEPT ![s] = @ + 1]
            /\ UNCHANGED <<privFree, privHeld>>
  /\ left' = [left EXCEPT ![s] = @ - 1]
  /\ inflight' = [inflight EXCEPT ![s] = @ + 1]
  /\ UNCHANGED <<tstate, bstate, bheld, scan>>

Block(s) ==
  /\ tstate[s] = "running" /\ left[s] > 0 /\ ~CanTake(s)
  /\ tstate' = [tstate EXCEPT ![s] = "waitpage"]
  /\ UNCHANGED <<left, inflight, privFree, privHeld, pool, sharedHeld, bstate, bheld, scan>>

Unblock(s) ==
  /\ tstate[s] = "waitpage" /\ CanTake(s)
  /\ tstate' = [tstate EXCEPT ![s] = "running"]
  /\ UNCHANGED <<left, inflight, privFree, privHeld, pool, sharedHeld, bstate, bheld, scan>>

Finish(s) ==
  /\ tstate[s] = "running" /\ left[s] = 0
  /\ tstate' = [tstate EXCEPT ![s] = "done"]
  /\ UNCHANGED <<left, inflight, privFree, privHeld, pool, sharedHeld, bstate, bheld, scan>>

-----------------------------------------------------------------------------
(* Backend *)

\* Give one page back: overflow first, so the reserved page stays with the session.
ReturnPage(s) ==
  IF sharedHeld[s] > 0
    THEN /\ pool' = pool + 1
         /\ sharedHeld' = [sharedHeld EXCEPT ![s] = @ - 1]
         /\ UNCHANGED <<privFree, privHeld>>
    ELSE /\ privFree' = [privFree EXCEPT ![s] = @ + 1]
         /\ privHeld' = [privHeld EXCEPT ![s] = @ - 1]
         /\ UNCHANGED <<pool, sharedHeld>>

\* The next chunk arrived.  With FreeBeforeWait = FALSE the page of the
\* previous chunk is only given back now.
Pull(s) ==
  /\ bstate[s] = "pull" /\ inflight[s] > 0
  /\ inflight' = [inflight EXCEPT ![s] = @ - 1]
  /\ bstate' = [bstate EXCEPT ![s] = "consuming"]
  /\ IF bheld[s] THEN ReturnPage(s) ELSE UNCHANGED <<privFree, privHeld, pool, sharedHeld>>
  /\ bheld' = [bheld EXCEPT ![s] = TRUE]
  /\ UNCHANGED <<tstate, left, scan>>

\* The chunk is converted; with FreeBeforeWait the page goes back right away.
Done(s) ==
  /\ bstate[s] = "consuming"
  /\ bstate' = [bstate EXCEPT ![s] = "pull"]
  /\ IF FreeBeforeWait
       THEN ReturnPage(s) /\ bheld' = [bheld EXCEPT ![s] = FALSE]
       ELSE UNCHANGED <<privFree, privHeld, pool, sharedHeld, bheld>>
  /\ UNCHANGED <<tstate, left, inflight, scan>>

BackendFinish(s) ==
  /\ bstate[s] = "pull" /\ tstate[s] = "done" /\ inflight[s] = 0
  /\ \A c \in Scanners : sstate[s][c] = "done"
  /\ IF bheld[s] THEN ReturnPage(s) ELSE UNCHANGED <<privFree, privHeld, pool, sharedHeld>>
  /\ bheld' = [bheld EXCEPT ![s] = FALSE]
  /\ bstate' = [bstate EXCEPT ![s] = "detached"]
  /\ UNCHANGED <<tstate, left, inflight, scan>>

\* The backend answers the request in flight: it writes rows into the lent
\* page.  It only does so while it waits for the worker, not while it
\* consumes a chunk.
Serve(s) ==
  /\ bstate[s] = "pull" /\ rpc[s] # NoRpc
  /\ sstate' = [sstate EXCEPT ![s][rpc[s]] = "written"]
  /\ rpc' = [rpc EXCEPT ![s] = NoRpc]
  /\ UNCHANGED <<result, privFree, pool, bstate, sleft, spage>>

OverflowScanPages(s) == Cardinality({c \in Scanners : spage[s][c] = "overflow"})

\* Abort: the worker reclaims every page the session held, in either direction.
Abort(s) ==
  /\ bstate[s] \in {"pull", "consuming"}
  /\ sstate' = [sstate EXCEPT ![s] = [c \in Scanners |-> "done"]]
  /\ sleft' = [sleft EXCEPT ![s] = [c \in Scanners |-> 0]]
  /\ spage' = [spage EXCEPT ![s] = [c \in Scanners |-> "none"]]
  /\ rpc' = [rpc EXCEPT ![s] = NoRpc]
  /\ pool' = pool + sharedHeld[s] + OverflowScanPages(s)
  /\ sharedHeld' = [sharedHeld EXCEPT ![s] = 0]
  /\ privFree' = [privFree EXCEPT ![s] = IF ReservePerSession THEN ReservedPages ELSE 0]
  /\ privHeld' = [privHeld EXCEPT ![s] = 0]
  /\ inflight' = [inflight EXCEPT ![s] = 0]
  /\ bheld' = [bheld EXCEPT ![s] = FALSE]
  /\ bstate' = [bstate EXCEPT ![s] = "detached"]
  /\ tstate' = [tstate EXCEPT ![s] = "done"]
  /\ left' = [left EXCEPT ![s] = 0]

-----------------------------------------------------------------------------
(* Scanner: rows the backend writes and the worker reads *)

\* Take a page to lend: an overflow page first, since only those may stay
\* pinned; else a reserved one.  Without a page the scanner waits.
ScanTake(s, c) ==
  /\ sstate[s][c] = "idle" /\ sleft[s][c] > 0 /\ CanTake(s)
  /\ IF pool > 0
       THEN /\ pool' = pool - 1
            /\ spage' = [spage EXCEPT ![s][c] = "overflow"]
            /\ UNCHANGED privFree
       ELSE /\ privFree' = [privFree EXCEPT ![s] = @ - 1]
            /\ spage' = [spage EXCEPT ![s][c] = "reserve"]
            /\ UNCHANGED pool
  /\ sstate' = [sstate EXCEPT ![s][c] = "haspage"]
  /\ UNCHANGED <<result, bstate, sleft, rpc>>

\* Send the request with the page; one request per session is in flight.
ScanRequest(s, c) ==
  /\ sstate[s][c] = "haspage" /\ rpc[s] = NoRpc
  /\ rpc' = [rpc EXCEPT ![s] = c]
  /\ sstate' = [sstate EXCEPT ![s][c] = "lent"]
  /\ UNCHANGED <<result, privFree, pool, bstate, sleft, spage>>

ReturnScanPage(s, c) ==
  /\ IF spage[s][c] = "overflow"
       THEN pool' = pool + 1 /\ UNCHANGED privFree
       ELSE privFree' = [privFree EXCEPT ![s] = @ + 1] /\ UNCHANGED pool
  /\ spage' = [spage EXCEPT ![s][c] = "none"]

\* Read the rows.  An overflow page is read in place and stays pinned; a
\* reserved page is copied out and goes back before the engine runs on.
ScanRead(s, c) ==
  /\ sstate[s][c] = "written"
  /\ sleft' = [sleft EXCEPT ![s][c] = @ - 1]
  /\ IF spage[s][c] = "reserve" /\ CopyOutReserved
       THEN ReturnScanPage(s, c) /\ sstate' = [sstate EXCEPT ![s][c] = "idle"]
       ELSE sstate' = [sstate EXCEPT ![s][c] = "pinned"] /\ UNCHANGED <<privFree, pool, spage>>
  /\ UNCHANGED <<result, bstate, rpc>>

\* The engine lets go of a pinned page.  It may sit on it for as long as any
\* thread of the session waits for a page: the pipeline that holds the rows
\* can be blocked behind that thread.
Unpin(s, c) ==
  /\ sstate[s][c] = "pinned" /\ ~SessionWaits(s)
  /\ ReturnScanPage(s, c)
  /\ sstate' = [sstate EXCEPT ![s][c] = "idle"]
  /\ UNCHANGED <<result, bstate, sleft, rpc>>

ScanFinish(s, c) ==
  /\ sstate[s][c] = "idle" /\ sleft[s][c] = 0
  /\ sstate' = [sstate EXCEPT ![s][c] = "done"]
  /\ UNCHANGED <<result, privFree, pool, bstate, sleft, spage, rpc>>

-----------------------------------------------------------------------------

AllDone == \A s \in Sessions : tstate[s] = "done" /\ bstate[s] = "detached"
Terminating == AllDone /\ UNCHANGED vars

Next ==
  \/ \E s \in Sessions :
       \/ Produce(s) \/ Block(s) \/ Unblock(s) \/ Finish(s)
       \/ Pull(s) \/ Done(s) \/ BackendFinish(s) \/ Abort(s) \/ Serve(s)
       \/ \E c \in Scanners :
            ScanTake(s, c) \/ ScanRequest(s, c) \/ ScanRead(s, c) \/ Unpin(s, c) \/ ScanFinish(s, c)
  \/ Terminating

Fairness ==
  /\ \A s \in Sessions :
       /\ WF_vars(Produce(s)) /\ WF_vars(Block(s)) /\ WF_vars(Unblock(s)) /\ WF_vars(Finish(s))
       /\ \A c \in Scanners :
            /\ WF_vars(ScanTake(s, c)) /\ WF_vars(ScanRequest(s, c)) /\ WF_vars(ScanRead(s, c))
            /\ WF_vars(Unpin(s, c)) /\ WF_vars(ScanFinish(s, c))
  /\ \A s \in FairBackends :
       WF_vars(Pull(s)) /\ WF_vars(Done(s)) /\ WF_vars(BackendFinish(s)) /\ WF_vars(Serve(s))

Spec == Init /\ [][Next]_vars /\ Fairness

(* Safety *)

Held(s) == privHeld[s] + sharedHeld[s]

\* Every page is free or held by exactly one session.
RECURSIVE Sum(_, _)
Sum(f, set) == IF set = {} THEN 0 ELSE LET x == CHOOSE y \in set : TRUE IN f[x] + Sum(f, set \ {x})

ScanPages(s) == Cardinality({c \in Scanners : spage[s][c] # "none"})

PageConservation ==
  pool + Sum(privFree, Sessions) + Sum(privHeld, Sessions) + Sum(sharedHeld, Sessions) +
    Sum([s \in Sessions |-> ScanPages(s)], Sessions) = TotalPages

\* A reserved page is never left pinned: it always comes back to its session.
ReserveNeverPinned ==
  CopyOutReserved =>
    \A s \in Sessions, c \in Scanners : sstate[s][c] = "pinned" => spage[s][c] = "overflow"


(* Liveness *)

\* A session whose backend keeps consuming always completes, whatever the
\* other backends do and however many pages they sit on.
FairSessionsComplete ==
  \A s \in FairBackends : <>(tstate[s] = "done" /\ bstate[s] = "detached")

=============================================================================
