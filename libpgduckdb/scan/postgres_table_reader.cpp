#include "pgddb/scan/postgres_table_reader.hpp"
#include "pgddb/pgddb_process_lock.hpp"
#include "pgddb/pgddb_utils.hpp"
#include "pgddb/utility/signal_guard.hpp"

extern "C" {
#include "postgres.h"
#include "access/htup_details.h"
#include "miscadmin.h"
#include "access/xact.h"
#include "commands/explain.h"
#if PG_VERSION_NUM >= 180000
#include "commands/explain_format.h"
#include "commands/explain_state.h"
#endif
#include "executor/executor.h"
#include "executor/execParallel.h"
#include "executor/tqueue.h"
#include "optimizer/planmain.h"
#include "optimizer/planner.h"
#include "tcop/tcopprot.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/wait_event.h"
#include "storage/latch.h"
#if PG_VERSION_NUM >= 190000
#include "storage/waiteventset.h"
#endif
}

#include "pgddb/vendor/pg_list.hpp"

#include <cmath>

namespace pgddb {

bool duckdb_log_pg_explain = false;
int duckdb_max_workers_per_postgres_scan = 2;

PostgresTableReader::PostgresTableReader()
    : table_scan_query(), table_scan_query_desc(nullptr), table_scan_planstate(nullptr),
      parallel_executor_info(nullptr), parallel_worker_readers(nullptr), slot(nullptr), thread_slots_context(nullptr),
      nworkers_launched(0), nreaders(0), next_parallel_reader(0), entered_parallel_mode(false), cleaned_up(false) {
}

void
PostgresTableReader::Init(std::string _table_scan_query, bool count_tuples_only) {
	table_scan_query = std::move(_table_scan_query);
	std::lock_guard<std::recursive_mutex> lock(GlobalProcessLock::GetLock());
	// Setting up a parallel scan creates DSM segments, which saves and restores the signal mask.
	ThreadSignalUnblockGuard signal_mask_guard;
	PostgresScopedStackReset scoped_stack_reset;
	PostgresMemberGuard(PostgresTableReader::InitUnsafe, count_tuples_only);
}

void
PostgresTableReader::InitUnsafe(bool count_tuples_only) {
	const char *query_text = table_scan_query.c_str();
	List *raw_parsetree_list = pg_parse_query(query_text);
	Assert(list_length(raw_parsetree_list) == 1);
	RawStmt *raw_parsetree = linitial_node(RawStmt, raw_parsetree_list);

#if PG_VERSION_NUM >= 150000
	List *query_list = pg_analyze_and_rewrite_fixedparams(raw_parsetree, query_text, nullptr, 0, nullptr);
#else
	List *query_list = pg_analyze_and_rewrite(raw_parsetree, query_text, nullptr, 0, nullptr);
#endif

	Assert(list_length(query_list) == 1);
	Query *query = linitial_node(Query, query_list);

	Assert(list_length(query->rtable) == 1);
	RangeTblEntry *rte = linitial_node(RangeTblEntry, query->rtable);

	char persistence = get_rel_persistence(rte->relid);

#if PG_VERSION_NUM >= 190000
	PlannedStmt *planned_stmt = standard_planner(query, query_text, 0, nullptr, nullptr);
#else
	PlannedStmt *planned_stmt = standard_planner(query, query_text, 0, nullptr);
#endif

	table_scan_query_desc = CreateQueryDesc(planned_stmt, query_text, GetActiveSnapshot(), InvalidSnapshot,
	                                        None_Receiver, nullptr, nullptr, 0);

	standard_ExecutorStart(table_scan_query_desc, 0);

	table_scan_planstate = ExecInitNode(planned_stmt->planTree, table_scan_query_desc->estate, 0);

	bool run_scan_with_parallel_workers = persistence != RELPERSISTENCE_TEMP;
	run_scan_with_parallel_workers &= duckdb_max_workers_per_postgres_scan > 0;
	run_scan_with_parallel_workers &= CanTableScanRunInParallel(table_scan_query_desc->planstate->plan);

	/* Temp tables cannot be excuted with parallel workers, and whole plan should be parallel aware */
	if (run_scan_with_parallel_workers) {
		InitRunWithParallelScan(planned_stmt, count_tuples_only);
	}

	if (duckdb_log_pg_explain) {
		ExplainState *es = (ExplainState *)palloc0(sizeof(ExplainState));
		es->str = makeStringInfo();
		es->format = EXPLAIN_FORMAT_TEXT;
		ExplainPrintPlan(es, table_scan_query_desc);
		elog(NOTICE, "(PGDuckDB/PostgresTableReader)\n\nQUERY: %s\nRUNNING: %s.\nEXECUTING: \n%s", query_text,
		     !nreaders ? "IN PROCESS THREAD" : psprintf("ON %d PARALLEL WORKER(S)", nreaders), es->str->data);
	}

	slot = ExecInitExtraTupleSlot(table_scan_query_desc->estate, table_scan_planstate->ps_ResultTupleDesc,
	                              &TTSOpsMinimalTuple);
}

void
PostgresTableReader::InitRunWithParallelScan(PlannedStmt *planned_stmt, bool count_tuples_only) {
	int parallel_workers = 0;
	if (count_tuples_only) {
		/* For count_tuples_only we will try to execute aggregate node on table scan */
		planned_stmt->planTree->parallel_aware = true;
		MarkPlanParallelAware((Plan *)table_scan_query_desc->planstate->plan->lefttree);
		parallel_workers = ParallelWorkerNumber(planned_stmt->planTree->lefttree->plan_rows);
	} else {
		MarkPlanParallelAware(table_scan_query_desc->planstate->plan);
		parallel_workers = ParallelWorkerNumber(planned_stmt->planTree->plan_rows);
	}

	bool interrupts_can_be_process = INTERRUPTS_CAN_BE_PROCESSED();
	if (!interrupts_can_be_process) {
		RESUME_CANCEL_INTERRUPTS();
	}

	EnterParallelMode();
	entered_parallel_mode = true;

	ParallelContext *pcxt;
	parallel_executor_info =
	    ExecInitParallelPlan(table_scan_planstate, table_scan_query_desc->estate, nullptr, parallel_workers, -1);
	pcxt = parallel_executor_info->pcxt;
	LaunchParallelWorkers(pcxt);
	nworkers_launched = pcxt->nworkers_launched;

	if (pcxt->nworkers_launched > 0) {
		ExecParallelCreateReaders(parallel_executor_info);
		nreaders = pcxt->nworkers_launched;
		parallel_worker_readers = (void **)palloc(nreaders * sizeof(TupleQueueReader *));
		memcpy(parallel_worker_readers, parallel_executor_info->reader, nreaders * sizeof(TupleQueueReader *));
	}

	if (!interrupts_can_be_process) {
		HOLD_CANCEL_INTERRUPTS();
	}
}

TupleTableSlot *
PostgresTableReader::InitTupleSlot() {
	D_ASSERT(!cleaned_up);
	return PostgresMemberGuard(PostgresTableReader::InitTupleSlotUnsafe);
}

/*
 * DuckDB threads deform these slots without GlobalProcessLock, and deforming caches attribute offsets in the
 * descriptor, so each slot gets its own copy. They live in a transaction-level context: on abort the scan's
 * executor state is freed before the DuckDB query that still uses the slots is stopped.
 */
TupleTableSlot *
PostgresTableReader::InitTupleSlotUnsafe() {
	if (!thread_slots_context) {
		thread_slots_context =
		    AllocSetContextCreate(TopTransactionContext, "PostgresTableReaderThreadSlots", ALLOCSET_SMALL_SIZES);
	}
	MemoryContext old_context = MemoryContextSwitchTo(thread_slots_context);
	TupleDesc tuple_desc = CreateTupleDescCopy(table_scan_planstate->ps_ResultTupleDesc);
	TupleTableSlot *thread_slot = MakeSingleTupleTableSlot(tuple_desc, &TTSOpsMinimalTuple);
	MemoryContextSwitchTo(old_context);
	return thread_slot;
}

PostgresTableReader::~PostgresTableReader() {
	if (cleaned_up) {
		return;
	}
	std::lock_guard<std::recursive_mutex> lock(GlobalProcessLock::GetLock());
	// Must not throw from a destructor; the abort that follows a failed query releases what is left behind.
	try {
		Cleanup();
	} catch (std::exception &ex) {
		pd_log(LOG, "(PGDuckDB/~PostgresTableReader) Failed to clean up Postgres scan: %s",
		       duckdb::ErrorData(ex).RawMessage().c_str());
	}
}

void
PostgresTableReader::Cleanup() {
	D_ASSERT(!cleaned_up);
	cleaned_up = true;
	if (!IsTransactionState()) {
		// The (sub)transaction abort already released what the scan uses; tearing it down would release it twice.
		Abandon();
		return;
	}
	ThreadSignalUnblockGuard signal_mask_guard;
	PostgresScopedStackReset scoped_stack_reset;
	try {
		PostgresMemberGuard(PostgresTableReader::CleanupUnsafe);
	} catch (...) {
		// The query can still succeed (e.g. a worker error after a LIMIT was satisfied), so finish like an abort
		// does. This also drops our parallel context, whose messages would otherwise fail every later cleanup.
		try {
			PostgresMemberGuard(PostgresTableReader::CleanupAfterErrorUnsafe);
		} catch (std::exception &ex) {
			pd_log(LOG, "(PGDuckDB/Cleanup) Failed to finish the cleanup of a Postgres scan: %s",
			       duckdb::ErrorData(ex).RawMessage().c_str());
		}
		throw;
	}
}

void
PostgresTableReader::Abandon() {
	table_scan_planstate = nullptr;
	parallel_executor_info = nullptr;
	parallel_worker_readers = nullptr;
	nreaders = 0;
	table_scan_query_desc = nullptr;
	entered_parallel_mode = false;
	thread_slots_context = nullptr;
}

/* Each step clears its member before it runs, so a step that failed is not retried after the error. */
void
PostgresTableReader::CleanupUnsafe() {
	if (table_scan_planstate) {
		PlanState *planstate = table_scan_planstate;
		table_scan_planstate = nullptr;
		ExecEndNode(planstate);
	}

	if (parallel_executor_info != NULL) {
		// ExecParallelFinish only reads worker messages when ParallelMessagePending is set, and an error caught
		// while processing another scan's messages can have consumed the flag; without it the wait never ends.
		ParallelMessagePending = true;
		InterruptPending = true;
		ExecParallelFinish(parallel_executor_info);
	}

	FinishCleanupUnsafe();
}

/* The part of the cleanup that does not wait for the parallel workers to finish. */
void
PostgresTableReader::FinishCleanupUnsafe() {
	if (parallel_executor_info != NULL) {
		ParallelExecutorInfo *pei = parallel_executor_info;
		parallel_executor_info = nullptr;
		// If this fails, our parallel context can still be active, so stay in parallel mode.
		bool exit_parallel_mode = entered_parallel_mode;
		entered_parallel_mode = false;
		ExecParallelCleanup(pei);
		entered_parallel_mode = exit_parallel_mode;
	}

	if (parallel_worker_readers) {
		pfree(parallel_worker_readers);
		parallel_worker_readers = nullptr;
	}

	if (table_scan_query_desc) {
		QueryDesc *query_desc = table_scan_query_desc;
		table_scan_query_desc = nullptr;
		standard_ExecutorFinish(query_desc);
		standard_ExecutorEnd(query_desc);
		FreeQueryDesc(query_desc);
	}

	if (entered_parallel_mode) {
		entered_parallel_mode = false;
		ExitParallelMode();
	}

	if (thread_slots_context) {
		MemoryContext context = thread_slots_context;
		thread_slots_context = nullptr;
		MemoryContextDelete(context);
	}
}

void
PostgresTableReader::CleanupAfterErrorUnsafe() {
	// Pending parallel messages would raise the same errors again.
	HOLD_INTERRUPTS();
	FinishCleanupUnsafe();
	RESUME_INTERRUPTS();
}

/*
 * 0 disables parallelism; cardinality <= 2^16 uses one worker; above that, up to
 * `duckdb_max_workers_per_postgres_scan` capped by `max_parallel_workers`.
 */
int
PostgresTableReader::ParallelWorkerNumber(Cardinality cardinality) {
	static const int cardinality_threshold = 1 << 16;
	if (!duckdb_max_workers_per_postgres_scan) {
		return 0;
	}
	if (cardinality <= cardinality_threshold) {
		return 1;
	}
	return std::min(duckdb_max_workers_per_postgres_scan, max_parallel_workers);
}

bool
PostgresTableReader::CanTableScanRunInParallel(Plan *plan) {
	switch (nodeTag(plan)) {
	case T_SeqScan:
	case T_IndexScan:
	case T_IndexOnlyScan:
	case T_BitmapHeapScan:
		return true;
	case T_Append: {
		ListCell *l;
		foreach (l, ((Append *)plan)->appendplans) {
			if (!CanTableScanRunInParallel((Plan *)lfirst(l))) {
				return false;
			}
		}
		return true;
	}
	/* This is special case for COUNT(*) */
	case T_Agg:
		return CanTableScanRunInParallel(outerPlan(plan));
	default:
		return false;
	}
}

bool
PostgresTableReader::MarkPlanParallelAware(Plan *plan) {
	switch (nodeTag(plan)) {
	case T_SeqScan:
	case T_IndexScan:
	case T_IndexOnlyScan:
	case T_Append: {
		plan->parallel_aware = true;
		return true;
	}
	case T_BitmapHeapScan: {
		plan->parallel_aware = true;
		return MarkPlanParallelAware(plan->lefttree);
	}
	case T_BitmapIndexScan: {
		((BitmapIndexScan *)plan)->isshared = true;
		return true;
	}
	case T_BitmapAnd: {
		return MarkPlanParallelAware((Plan *)linitial(((BitmapAnd *)plan)->bitmapplans));
	}
	case T_BitmapOr: {
		((BitmapOr *)plan)->isshared = true;
		return MarkPlanParallelAware((Plan *)linitial(((BitmapOr *)plan)->bitmapplans));
	}
	default: {
		std::ostringstream oss;
		oss << "Unknown postgres scan query plan node: " << nodeTag(plan);
		throw duckdb::Exception(duckdb::ExceptionType::EXECUTOR, oss.str().c_str());
	}
	}
}

/* GlobalProcessLock must be held before calling this. */
TupleTableSlot *
PostgresTableReader::GetNextTuple() {
	/*
	 * Above the guard, not below it: the guard's sigsetjmp lives in its own frame, so a longjmp
	 * from the scan skips every frame deeper than that one. Here the guard's throw unwinds this
	 * frame normally and restore_stack_base runs. Same reason as Init/Cleanup.
	 */
	PostgresScopedStackReset scoped_stack_reset;
	return PostgresMemberGuard(PostgresTableReader::GetNextTupleUnsafe);
}

TupleTableSlot *
PostgresTableReader::GetNextTupleUnsafe() {
	if (nreaders > 0) {
		MinimalTuple worker_minmal_tuple = GetNextWorkerTuple();
		if (HeapTupleIsValid(worker_minmal_tuple)) {
			ExecStoreMinimalTuple(worker_minmal_tuple, slot, false);
			return slot;
		}
	}

	return ExecNextTupleUnsafe();
}

TupleTableSlot *
PostgresTableReader::ExecNextTupleUnsafe() {
	table_scan_query_desc->estate->es_query_dsa = parallel_executor_info ? parallel_executor_info->area : NULL;
	TupleTableSlot *thread_scan_slot = ExecProcNode(table_scan_planstate);
	table_scan_query_desc->estate->es_query_dsa = NULL;
	return TupIsNull(thread_scan_slot) ? ExecClearTuple(slot) : thread_scan_slot;
}

static inline void
CopyMinimalTuple(MinimalTuple src_minimal_tuple, std::vector<uint8_t> &dst_buffer) {
	/* A tuple queue message is exactly t_len bytes long. */
	Size tuple_size = src_minimal_tuple->t_len;
	dst_buffer.resize(tuple_size);
	memcpy(dst_buffer.data(), src_minimal_tuple, tuple_size);
}

/* Only valid when the scan runs with parallel workers; caller must hold GlobalProcessLock. */
int
PostgresTableReader::GetNextMinimalWorkerTuples(std::vector<uint8_t> *minimal_tuple_buffers, int max) {
	return PostgresMemberGuard(PostgresTableReader::GetNextMinimalWorkerTuplesUnsafe, minimal_tuple_buffers, max);
}

int
PostgresTableReader::GetNextMinimalWorkerTuplesUnsafe(std::vector<uint8_t> *minimal_tuple_buffers, int max) {
	/* One guard (from GetNextMinimalWorkerTuples) covers the whole batch, not one per tuple. */
	int count = 0;
	for (; count < max; count++) {
		MinimalTuple worker_minmal_tuple = GetNextWorkerTuple();
		if (!HeapTupleIsValid(worker_minmal_tuple)) {
			minimal_tuple_buffers[count].resize(0);
			break;
		}
		CopyMinimalTuple(worker_minmal_tuple, minimal_tuple_buffers[count]);
	}
	return count;
}

int
PostgresTableReader::GetNextInProcessTuples(TupleTableSlot **slots, int max) {
	/* Above the guard, for the reason in GetNextTuple. */
	PostgresScopedStackReset scoped_stack_reset;
	return PostgresMemberGuard(PostgresTableReader::GetNextInProcessTuplesUnsafe, slots, max);
}

int
PostgresTableReader::GetNextInProcessTuplesUnsafe(TupleTableSlot **slots, int max) {
	/* One guard (from GetNextInProcessTuples) covers the whole batch, not one per tuple. */
	int count = 0;
	for (; count < max; count++) {
		TupleTableSlot *thread_scan_slot = ExecNextTupleUnsafe();
		if (TupIsNull(thread_scan_slot)) {
			break;
		}
		/* Copy is required: the scan node reuses `thread_scan_slot` on the next ExecProcNode call. */
		ExecCopySlot(slots[count], thread_scan_slot);
	}
	return count;
}

bool
PostgresTableReader::GetNextCount(uint64_t *count_out) {
	TupleTableSlot *next_slot = GetNextTuple();
	if (TupIsNull(next_slot)) {
		return false;
	}
	slot_getallattrs(next_slot);
	*count_out = next_slot->tts_values[0];
	return true;
}

MinimalTuple
PostgresTableReader::GetNextWorkerTuple() {
	int nvisited = 0;
	TupleQueueReader *reader = NULL;
	MinimalTuple minimal_tuple = NULL;
	bool readerdone = false;
	/* Stop condition guards against another thread having already finished the scan and freed readers. */
	for (; next_parallel_reader < nreaders;) {
		reader = (TupleQueueReader *)parallel_worker_readers[next_parallel_reader];

		minimal_tuple = TupleQueueReaderNext(reader, true, &readerdone);

		if (readerdone) {
			--nreaders;
			if (nreaders == 0) {
				return NULL;
			}

			memmove(&parallel_worker_readers[next_parallel_reader], &parallel_worker_readers[next_parallel_reader + 1],
			        sizeof(TupleQueueReader *) * (nreaders - next_parallel_reader));
			if (next_parallel_reader >= nreaders) {
				next_parallel_reader = 0;
			}
			continue;
		}

		if (minimal_tuple) {
			return minimal_tuple;
		}

		next_parallel_reader++;
		if (next_parallel_reader >= nreaders) {
			next_parallel_reader = 0;
		}

		nvisited++;
		if (nvisited >= nreaders) {
			/* Safe because callers of GetNextTuple()/GetNextWorkerTuple() hold GlobalProcessLock. */
			WaitLatch(MyLatch, WL_LATCH_SET | WL_EXIT_ON_PM_DEATH, 0, PG_WAIT_EXTENSION);
			/* No PostgresFunctionGuard: ResetLatch is trivial. */
			ResetLatch(MyLatch);
			nvisited = 0;
		}
	}

	return NULL;
}

} // namespace pgddb
