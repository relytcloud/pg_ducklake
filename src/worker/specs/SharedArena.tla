----------------------------- MODULE SharedArena -----------------------------
(***************************************************************************)
(* One page arena shared by every session of a worker, used in both        *)
(* directions.  A session thread takes a page to write a result chunk, the *)
(* backend consumes the chunk and frees the page.  A scanner (a scan of    *)
(* rows that the backend produces) sends requests that lend the backend    *)
(* one page or several; the backend writes rows into as many of them as it *)
(* has rows for while it serves the request, and the scanner reads them.   *)
(* Only the worker takes pages.                                            *)
(* Every admitted session owns its reserved pages; the rest of the arena   *)
(* is a shared overflow, so the arena bounds memory and throttles sessions *)
(* that outrun their backends without letting one stalled backend starve   *)
(* the others.  A request waits for its first page only and takes the      *)
(* others from free overflow in the same step.  A page read by a scanner   *)
(* may stay referenced by the engine (pinned) only if it came from the     *)
(* overflow and the session's scanners stay within their quota of such     *)
(* pages; any other page is copied out and goes back at once.              *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
  Sessions,          \* sessions served by one worker
  ReservedPages,     \* pages reserved for each session
  SharedPages,       \* overflow pages beyond the reserved ones
  Chunks,            \* chunks each session produces
  Scanners,          \* scans of backend rows in each session
  Batches,           \* pages of rows each scanner reads from the backend
  MaxLend,           \* pages one request may lend
  LendQuota,         \* overflow pages the scanners of one session may hold to read in place
  FairBackends,      \* backends that keep consuming; the others may stall forever
  \* Bug switches.  TRUE is the proposed behaviour.
  ReservePerSession, \* a session's reserved pages are never lent to another session
  FreeBeforeWait,    \* the backend frees a consumed page before waiting for the next chunk
  CopyOutReserved,   \* rows read from a reserved page are copied out; the page is never pinned
  AtomicTake,        \* a request takes its pages in one step and waits for the first one only
  ExtrasFromOverflow,\* the pages of a request beyond the first never come from the reserve
  BoundPins          \* at its quota a session's page is copied out instead of pinned, and no extra page is taken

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
  sstate,     \* scanner: idle | acquiring | lent | written | done
  sleft,      \* pages of rows the scanner still has to read
  want,       \* pages the scanner's request asks for
  fl,         \* pages of the request: o overflow to read in place, t overflow to copy out, r reserved
  used,       \* pages of the request the backend wrote
  pinO,       \* overflow pages the engine references for the scanner
  pinR,       \* reserved pages the engine references for the scanner (bug modes only)
  rpc         \* the scanner that holds the session's request slot, or NoRpc

result == <<tstate, left, inflight, privHeld, sharedHeld, bheld>>
scan == <<sstate, sleft, want, fl, used, pinO, pinR, rpc>>
vars == <<tstate, left, inflight, privFree, privHeld, pool, sharedHeld, bstate, bheld,
          sstate, sleft, want, fl, used, pinO, pinR, rpc>>

NoRpc == "none"
NoPages == [o |-> 0, t |-> 0, r |-> 0]

TotalPages == Cardinality(Sessions) * ReservedPages + SharedPages

Min(a, b) == IF a < b THEN a ELSE b

RECURSIVE Sum(_, _)
Sum(f, set) == IF set = {} THEN 0 ELSE LET x == CHOOSE y \in set : TRUE IN f[x] + Sum(f, set \ {x})

Lent(s, c) == fl[s][c].o + fl[s][c].t + fl[s][c].r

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
  /\ sstate \in [Sessions -> [Scanners -> {"idle", "acquiring", "lent", "written", "done"}]]
  /\ sleft \in [Sessions -> [Scanners -> 0..Batches]]
  /\ want \in [Sessions -> [Scanners -> 0..MaxLend]]
  /\ fl \in [Sessions -> [Scanners -> [o : 0..TotalPages, t : 0..1, r : 0..ReservedPages]]]
  /\ used \in [Sessions -> [Scanners -> 0..MaxLend]]
  /\ pinO \in [Sessions -> [Scanners -> 0..TotalPages]]
  /\ pinR \in [Sessions -> [Scanners -> 0..ReservedPages]]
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
  /\ want = [s \in Sessions |-> [c \in Scanners |-> 0]]
  /\ fl = [s \in Sessions |-> [c \in Scanners |-> NoPages]]
  /\ used = [s \in Sessions |-> [c \in Scanners |-> 0]]
  /\ pinO = [s \in Sessions |-> [c \in Scanners |-> 0]]
  /\ pinR = [s \in Sessions |-> [c \in Scanners |-> 0]]
  /\ rpc = [s \in Sessions |-> NoRpc]

CanTake(s) == privFree[s] > 0 \/ pool > 0

\* Overflow pages the session's scanners hold to read in place: lent or pinned.
InPlace(s) == Sum([c \in Scanners |-> fl[s][c].o + pinO[s][c]], Scanners)

\* Some thread of the session wants a page and finds none.
SessionWaits(s) ==
  \/ tstate[s] = "waitpage"
  \/ \E c \in Scanners : sstate[s][c] = "acquiring" /\ Lent(s, c) < want[s][c] /\ ~CanTake(s)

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
\* pages in order, as many as it has rows for or fewer, and says how many.
\* It only does so while it waits for the worker, not while it consumes a chunk.
Serve(s, n) ==
  /\ bstate[s] = "pull" /\ rpc[s] # NoRpc
  /\ LET c == rpc[s] IN
       /\ sstate[s][c] = "lent"
       /\ n \in 1..Min(Lent(s, c), sleft[s][c])
       /\ used' = [used EXCEPT ![s][c] = n]
       /\ sstate' = [sstate EXCEPT ![s][c] = "written"]
  /\ UNCHANGED <<result, privFree, pool, bstate, sleft, want, fl, pinO, pinR, rpc>>

ScanOverflow(s) == Sum([c \in Scanners |-> fl[s][c].o + fl[s][c].t + pinO[s][c]], Scanners)

\* Abort: the worker reclaims every page the session held, in either direction.
Abort(s) ==
  /\ bstate[s] \in {"pull", "consuming"}
  /\ sstate' = [sstate EXCEPT ![s] = [c \in Scanners |-> "done"]]
  /\ sleft' = [sleft EXCEPT ![s] = [c \in Scanners |-> 0]]
  /\ want' = [want EXCEPT ![s] = [c \in Scanners |-> 0]]
  /\ fl' = [fl EXCEPT ![s] = [c \in Scanners |-> NoPages]]
  /\ used' = [used EXCEPT ![s] = [c \in Scanners |-> 0]]
  /\ pinO' = [pinO EXCEPT ![s] = [c \in Scanners |-> 0]]
  /\ pinR' = [pinR EXCEPT ![s] = [c \in Scanners |-> 0]]
  /\ rpc' = [rpc EXCEPT ![s] = NoRpc]
  /\ pool' = pool + sharedHeld[s] + ScanOverflow(s)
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

\* Take the session's request slot and decide how many pages to ask for.
\* The scanner may still have pages pinned: the engine lets go when it likes.
ScanBegin(s, c, w) ==
  /\ sstate[s][c] = "idle" /\ sleft[s][c] > 0 /\ rpc[s] = NoRpc
  /\ rpc' = [rpc EXCEPT ![s] = c]
  /\ want' = [want EXCEPT ![s][c] = w]
  /\ sstate' = [sstate EXCEPT ![s][c] = "acquiring"]
  /\ UNCHANGED <<result, privFree, pool, bstate, sleft, fl, used, pinO, pinR>>

\* The first page of a request: an overflow page to read in place while the
\* session is within its quota; at the quota a reserved page, or an overflow
\* page that is copied out; a reserved page when the overflow is empty.
FirstPage(s) ==
  IF pool > 0 /\ (InPlace(s) < LendQuota \/ ~BoundPins) THEN "o"
  ELSE IF privFree[s] > 0 THEN "r"
  ELSE "t"

\* Pages beyond the first: free overflow pages within the quota, taken only
\* behind a first page that is read in place.  Never a reason to wait.
ExtraOverflow(s, c, first) ==
  IF first # "o" THEN 0
  ELSE IF BoundPins THEN Min(want[s][c] - 1, Min(pool - 1, LendQuota - InPlace(s) - 1))
  ELSE Min(want[s][c] - 1, pool - 1)

\* Bug mode: what the overflow does not give is taken from the reserve.
ExtraReserve(s, c, first, extra) ==
  IF ExtrasFromOverflow THEN 0
  ELSE Min(want[s][c] - 1 - extra, privFree[s] - (IF first = "r" THEN 1 ELSE 0))

\* Take every page of the request in one step and send it.
ScanTake(s, c) ==
  /\ AtomicTake
  /\ sstate[s][c] = "acquiring" /\ CanTake(s)
  /\ LET first == FirstPage(s)
         extra == ExtraOverflow(s, c, first)
         extraR == ExtraReserve(s, c, first, extra)
     IN /\ fl' = [fl EXCEPT ![s][c] = [o |-> (IF first = "o" THEN 1 ELSE 0) + extra,
                                       t |-> IF first = "t" THEN 1 ELSE 0,
                                       r |-> (IF first = "r" THEN 1 ELSE 0) + extraR]]
        /\ pool' = pool - (IF first = "r" THEN 0 ELSE 1) - extra
        /\ privFree' = [privFree EXCEPT ![s] = @ - (IF first = "r" THEN 1 ELSE 0) - extraR]
  /\ sstate' = [sstate EXCEPT ![s][c] = "lent"]
  /\ UNCHANGED <<result, bstate, sleft, want, used, pinO, pinR, rpc>>

\* Bug mode (AtomicTake = FALSE): take the pages one by one, keeping those
\* already taken while waiting for the next, and send once all are there.
ScanTakeOne(s, c) ==
  /\ ~AtomicTake
  /\ sstate[s][c] = "acquiring" /\ Lent(s, c) < want[s][c] /\ CanTake(s)
  /\ IF pool > 0
       THEN /\ pool' = pool - 1
            /\ fl' = [fl EXCEPT ![s][c].o = @ + 1]
            /\ UNCHANGED privFree
       ELSE /\ privFree' = [privFree EXCEPT ![s] = @ - 1]
            /\ fl' = [fl EXCEPT ![s][c].r = @ + 1]
            /\ UNCHANGED pool
  /\ UNCHANGED <<result, bstate, sstate, sleft, want, used, pinO, pinR, rpc>>

ScanSend(s, c) ==
  /\ ~AtomicTake
  /\ sstate[s][c] = "acquiring" /\ Lent(s, c) = want[s][c]
  /\ sstate' = [sstate EXCEPT ![s][c] = "lent"]
  /\ UNCHANGED <<result, privFree, pool, bstate, sleft, want, fl, used, pinO, pinR, rpc>>

\* The reply arrived.  Pages the backend did not write go back at once.  A
\* page to copy out goes back once its rows are copied; an overflow page read
\* in place stays pinned.  The backend writes the first page first: reserved
\* and copied-out pages are first pages, in-place overflow pages follow.
ScanRead(s, c) ==
  /\ sstate[s][c] = "written"
  /\ LET f == fl[s][c]
         u == used[s][c]
         firstR == IF f.r > 0 /\ f.o = 0 /\ f.t = 0 THEN 1 ELSE 0 \* the first page is a reserved one
         usedT == f.t
         usedO == Min(f.o, u - usedT - firstR)
         usedR == u - usedT - usedO
         keepR == IF CopyOutReserved /\ ExtrasFromOverflow THEN 0 ELSE usedR
     IN /\ pinO' = [pinO EXCEPT ![s][c] = @ + usedO]
        /\ pinR' = [pinR EXCEPT ![s][c] = @ + keepR]
        /\ pool' = pool + (f.o - usedO) + f.t
        /\ privFree' = [privFree EXCEPT ![s] = @ + (f.r - keepR)]
        /\ sleft' = [sleft EXCEPT ![s][c] = @ - u]
  /\ fl' = [fl EXCEPT ![s][c] = NoPages]
  /\ used' = [used EXCEPT ![s][c] = 0]
  /\ want' = [want EXCEPT ![s][c] = 0]
  /\ rpc' = [rpc EXCEPT ![s] = NoRpc]
  /\ sstate' = [sstate EXCEPT ![s][c] = "idle"]
  /\ UNCHANGED <<result, bstate>>

\* The engine lets go of a pinned page.  It may sit on it for as long as any
\* thread of the session waits for a page: the pipeline that holds the rows
\* can be blocked behind that thread.
Unpin(s, c) ==
  /\ ~SessionWaits(s)
  /\ \/ /\ pinO[s][c] > 0
        /\ pinO' = [pinO EXCEPT ![s][c] = @ - 1]
        /\ pool' = pool + 1
        /\ UNCHANGED <<privFree, pinR>>
     \/ /\ pinR[s][c] > 0
        /\ pinR' = [pinR EXCEPT ![s][c] = @ - 1]
        /\ privFree' = [privFree EXCEPT ![s] = @ + 1]
        /\ UNCHANGED <<pool, pinO>>
  /\ UNCHANGED <<result, bstate, sstate, sleft, want, fl, used, rpc>>

ScanFinish(s, c) ==
  /\ sstate[s][c] = "idle" /\ sleft[s][c] = 0 /\ pinO[s][c] = 0 /\ pinR[s][c] = 0
  /\ sstate' = [sstate EXCEPT ![s][c] = "done"]
  /\ UNCHANGED <<result, privFree, pool, bstate, sleft, want, fl, used, pinO, pinR, rpc>>

-----------------------------------------------------------------------------

AllDone == \A s \in Sessions : tstate[s] = "done" /\ bstate[s] = "detached"
Terminating == AllDone /\ UNCHANGED vars

Next ==
  \/ \E s \in Sessions :
       \/ Produce(s) \/ Block(s) \/ Unblock(s) \/ Finish(s)
       \/ Pull(s) \/ Done(s) \/ BackendFinish(s) \/ Abort(s)
       \/ \E n \in 1..MaxLend : Serve(s, n)
       \/ \E c \in Scanners :
            \/ \E w \in 1..MaxLend : ScanBegin(s, c, w)
            \/ ScanTake(s, c) \/ ScanTakeOne(s, c) \/ ScanSend(s, c)
            \/ ScanRead(s, c) \/ Unpin(s, c) \/ ScanFinish(s, c)
  \/ Terminating

Fairness ==
  /\ \A s \in Sessions :
       /\ WF_vars(Produce(s)) /\ WF_vars(Block(s)) /\ WF_vars(Unblock(s)) /\ WF_vars(Finish(s))
       /\ \A c \in Scanners :
            /\ WF_vars(\E w \in 1..MaxLend : ScanBegin(s, c, w))
            /\ WF_vars(ScanTake(s, c)) /\ WF_vars(ScanTakeOne(s, c)) /\ WF_vars(ScanSend(s, c))
            /\ WF_vars(ScanRead(s, c)) /\ WF_vars(Unpin(s, c)) /\ WF_vars(ScanFinish(s, c))
  /\ \A s \in FairBackends :
       /\ WF_vars(Pull(s)) /\ WF_vars(Done(s)) /\ WF_vars(BackendFinish(s))
       /\ WF_vars(\E n \in 1..MaxLend : Serve(s, n))

Spec == Init /\ [][Next]_vars /\ Fairness

(* Safety *)

Held(s) == privHeld[s] + sharedHeld[s]

ScanPages(s) == Sum([c \in Scanners |-> Lent(s, c) + pinO[s][c] + pinR[s][c]], Scanners)

\* Every page is free or held by exactly one session.
PageConservation ==
  pool + Sum(privFree, Sessions) + Sum(privHeld, Sessions) + Sum(sharedHeld, Sessions) +
    Sum([s \in Sessions |-> ScanPages(s)], Sessions) = TotalPages

\* A reserved page is never left pinned: it always comes back to its session.
ReserveNeverPinned == \A s \in Sessions, c \in Scanners : pinR[s][c] = 0

\* The scanners of one session never hold more than their quota of overflow
\* pages to read in place, lent or pinned, however long the engine keeps them.
LendBounded == \A s \in Sessions : InPlace(s) <= LendQuota

\* Beyond the quota a session holds at most the page of the one request in
\* flight, and only until its rows are copied out.
OneCopiedOutPage ==
  \A s \in Sessions : Sum([c \in Scanners |-> fl[s][c].t + fl[s][c].r], Scanners) <= 1

\* A request holds no page while it waits for one.
NoHoldAndWait ==
  \A s \in Sessions, c \in Scanners : sstate[s][c] = "acquiring" => Lent(s, c) = 0

(* Liveness *)

\* A session whose backend keeps consuming always completes, whatever the
\* other backends do and however many pages they sit on.
FairSessionsComplete ==
  \A s \in FairBackends : <>(tstate[s] = "done" /\ bstate[s] = "detached")

=============================================================================
