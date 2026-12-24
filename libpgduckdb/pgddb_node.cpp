#include "duckdb.hpp"
#include "duckdb/common/exception/conversion_exception.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/main/query_result_stream.hpp"

#include "pgddb/logger.hpp"
#include "pgddb/pgddb_planner.hpp"
#include "pgddb/pgddb_types.hpp"
#include "pgddb/pgddb_utils.hpp"
#include "pgddb/worker/duckdb_worker.hpp"
#include "pgddb/vendor/pg_explain.hpp"
#include "pgddb/pg/explain.hpp"
#include "pgddb/pg/interrupts.hpp"

extern "C" {
#include "postgres.h"
#include "miscadmin.h"
#include "storage/ipc.h"
#include "tcop/pquery.h"
#include "nodes/params.h"
#include "utils/ruleutils.h"
}

#include "pgddb/pgddb_node.hpp"
#include "pgddb/pgddb_duckdb.hpp"
#include "pgddb/utility/cpp_wrapper.hpp"
#include "pgddb/utility/signal_guard.hpp"

namespace pgddb {

bool explain_analyze = false;
bool explain_ctas = false;
duckdb::ProfilerPrintFormat explain_format = duckdb::ProfilerPrintFormat::Default();

#define NEED_JSON_PLAN(fmt) ((fmt) == duckdb::ProfilerPrintFormat::JSON())

CustomScanMethods scan_methods;

static CustomExecMethods scan_exec_methods;

typedef struct DuckdbScanState {
	CustomScanState css; /* must be first field */
	const CustomScan *custom_scan;
	const Query *query;
	ParamListInfo params;
	duckdb::Connection *duckdb_connection;
	duckdb::PreparedStatement *prepared_statement;
	bool is_explain_query;
	bool is_executed;
	bool fetch_next;
	duckdb::unique_ptr<duckdb::QueryResult> query_results;
	duckdb::unique_ptr<duckdb::QueryResultStream<>> query_stream;
	// Set when the query runs in the duckdb worker instead of in-process.
	duckdb::unique_ptr<RemoteResult> remote_result;
	duckdb::idx_t column_count;
	duckdb::unique_ptr<duckdb::DataChunk> current_data_chunk;
	duckdb::idx_t current_row;
	MemoryContextCallback release_callback;
} DuckdbScanState;

// An open DuckDB result blocks the connection for any later query, so this must run even if the scan never ends.
static void
ReleaseDuckdbResources(DuckdbScanState *state) {
	state->query_results.reset();
	state->query_stream.reset();
	// The chunk can reference the remote result's memory.
	state->current_data_chunk.reset();
	state->remote_result.reset();

	if (state->prepared_statement) {
		delete state->prepared_statement;
		state->prepared_statement = nullptr;
	}
}

static void
CleanupDuckdbScanState(DuckdbScanState *state) {
	MemoryContextReset(state->css.ss.ps.ps_ExprContext->ecxt_per_tuple_memory);
	ExecClearTuple(state->css.ss.ss_ScanTupleSlot);
	ReleaseDuckdbResources(state);
}

// On abort Postgres skips EndCustomScan and only deletes the executor's memory, so release from there.
static void
ReleaseDuckdbResourcesCallback(void *arg) {
	if (proc_exit_inprogress) {
		// A backend terminated mid-task can hold DuckDB locks that destroying its objects needs.
		return;
	}
	try {
		ReleaseDuckdbResources((DuckdbScanState *)arg);
	} catch (std::exception &ex) {
		pd_log(LOG, "(PGDuckDB/ReleaseDuckdbResourcesCallback) Failed to release DuckDB resources: %s",
		       duckdb::ErrorData(ex).RawMessage().c_str());
	}
}

static Node *Duckdb_CreateCustomScanState(CustomScan *cscan);
static void Duckdb_BeginCustomScan(CustomScanState *node, EState *estate, int eflags);
static TupleTableSlot *Duckdb_ExecCustomScan(CustomScanState *node);
static void Duckdb_EndCustomScan(CustomScanState *node);
static void Duckdb_ReScanCustomScan(CustomScanState *node);
static void Duckdb_ExplainCustomScan(CustomScanState *node, List *ancestors, ExplainState *es);
static inline void formatDuckDbPlanForPG(const char *duckdb_plan, ExplainState *es);

static Node *
Duckdb_CreateCustomScanState(CustomScan *cscan) {
	DuckdbScanState *duckdb_scan_state = (DuckdbScanState *)newNode(sizeof(DuckdbScanState), T_CustomScanState);
	CustomScanState *custom_scan_state = &duckdb_scan_state->css;
	duckdb_scan_state->custom_scan = cscan;

	duckdb_scan_state->query = (const Query *)linitial(cscan->custom_private);
	custom_scan_state->methods = &scan_exec_methods;
	return (Node *)custom_scan_state;
}

// The plan was built from a plan-time prepare; the executed query must agree.
static void
CheckResultTypes(DuckdbScanState *state, const duckdb::vector<duckdb::LogicalType> &result_types) {
	size_t target_list_length = static_cast<size_t>(list_length(state->custom_scan->custom_scan_tlist));

	if (result_types.size() != target_list_length) {
		elog(ERROR,
		     "(PGDuckDB/CreatePlan) Number of columns returned by DuckDB query changed between planning and "
		     "execution, expected %zu got %zu",
		     target_list_length, result_types.size());
	}

	for (size_t i = 0; i < result_types.size(); i++) {
		Oid postgres_column_oid = pgddb::GetPostgresDuckDBType(result_types[i], true);

		TargetEntry *target_entry = list_nth_node(TargetEntry, state->custom_scan->custom_scan_tlist, i);
		Var *var = castNode(Var, target_entry->expr);
		if (var->vartype != postgres_column_oid) {
			elog(ERROR, "Types returned by duckdb query changed between planning and execution, expected %d got %d",
			     var->vartype, postgres_column_oid);
		}
	}
}

static void
Duckdb_BeginCustomScan_Cpp(CustomScanState *cscanstate, EState *estate, int /*eflags*/) {
	DuckdbScanState *duckdb_scan_state = (DuckdbScanState *)cscanstate;

	duckdb_scan_state->release_callback.func = ReleaseDuckdbResourcesCallback;
	duckdb_scan_state->release_callback.arg = duckdb_scan_state;
	MemoryContextRegisterResetCallback(estate->es_query_cxt, &duckdb_scan_state->release_callback);

	StringInfo explain_prefix = makeStringInfo();

	bool is_explain_query = ActivePortal && ActivePortal->commandTag == CMDTAG_EXPLAIN;

	if (is_explain_query) {
		appendStringInfoString(explain_prefix, "EXPLAIN ");

		if (NEED_JSON_PLAN(explain_format))
			appendStringInfoChar(explain_prefix, '(');

		if (explain_analyze) {
			if (explain_ctas) {
				throw duckdb::NotImplementedException(
				    "Cannot use EXPLAIN ANALYZE with CREATE TABLE ... AS when using DuckDB execution");
			}
			if (NEED_JSON_PLAN(explain_format))
				appendStringInfoString(explain_prefix, "ANALYZE, ");
			else
				appendStringInfoString(explain_prefix, "ANALYZE ");
		}

		if (NEED_JSON_PLAN(explain_format)) {
			appendStringInfoString(explain_prefix, "FORMAT JSON )");
		}
	}

	duckdb_scan_state->params = estate->es_param_list_info;
	duckdb_scan_state->is_explain_query = is_explain_query;
	duckdb_scan_state->is_executed = false;
	duckdb_scan_state->fetch_next = true;
	duckdb_scan_state->css.ss.ps.ps_ResultTupleDesc = duckdb_scan_state->css.ss.ss_ScanTupleSlot->tts_tupleDescriptor;

	// The worker prepares and runs the query; its result schema is checked on the first fetch.
	if (pgddb_dispatch_hook) {
		duckdb_scan_state->remote_result =
		    pgddb_dispatch_hook(duckdb_scan_state->query, duckdb_scan_state->params, explain_prefix->data, false);
		if (duckdb_scan_state->remote_result) {
			return;
		}
	}

	duckdb::unique_ptr<duckdb::PreparedStatement> prepared_query =
	    Prepare(duckdb_scan_state->query, explain_prefix->data);

	if (prepared_query->HasError()) {
		// Rethrow the error itself, not its message, so a Postgres error keeps its SQLSTATE, detail and hint.
		prepared_query->GetErrorObject().Throw("DuckDB re-planning failed: ");
	}

	if (!is_explain_query) {
		CheckResultTypes(duckdb_scan_state, prepared_query->GetTypes());
	}

	duckdb_scan_state->duckdb_connection = pgddb::GetConnection();
	duckdb_scan_state->prepared_statement = prepared_query.release();
}

void
Duckdb_BeginCustomScan(CustomScanState *cscanstate, EState *estate, int eflags) {
	InvokeCPPFunc(Duckdb_BeginCustomScan_Cpp, cscanstate, estate, eflags);
}

static duckdb::unique_ptr<duckdb::DataChunk>
FetchChunk(DuckdbScanState *state) {
	if (state->remote_result) {
		return state->remote_result->Fetch();
	}
	if (!state->query_stream) {
		return state->query_results->Fetch();
	}
	// Like QueryResultStream::Fetch(), but polls for interrupts in between tasks: the next chunk can take
	// arbitrarily long, and Postgres only checks for interrupts once it gets a row.
	auto &stream = *state->query_stream;
	duckdb::unique_ptr<duckdb::DataChunk> chunk;
	while (true) {
		auto result_state = stream.TryFetch(chunk);
		if (chunk) {
			chunk->Flatten();
			return chunk;
		}
		if (result_state == duckdb::QueryResultState::FINISHED) {
			return nullptr;
		}
		if (result_state == duckdb::QueryResultState::EXECUTION_ERROR) {
			// A stream reports an execution or commit error as its end.
			stream.GetErrorObject().Throw();
		}
		if (pgddb::pg::QueryInterruptPending(true)) {
			// Stop the query before raising: a termination exits the process there.
			ReleaseDuckdbResources(state);
			ThrowQueryInterrupt("FetchChunk");
		}
		if (stream.ExecuteTask() == duckdb::QueryResultState::BLOCKED) {
			stream.WaitForTask();
		}
	}
}

static void
ExecuteQuery(DuckdbScanState *state) {
	auto &prepared = *state->prepared_statement;
	auto pg_params = state->params;
	const auto num_params = pg_params ? pg_params->numParams : 0;
	duckdb::identifier_map_t<duckdb::BoundParameterData> named_values;

	for (int i = 0; i < num_params; i++) {
		ParamExternData *pg_param;
		ParamExternData tmp_workspace;
		duckdb::Value duckdb_param;

		// paramFetch resolves dynamic params; fall back to the static array.
		if (pg_params->paramFetch != NULL) {
			pg_param = pg_params->paramFetch(pg_params, i + 1, false, &tmp_workspace);
		} else {
			pg_param = &pg_params->params[i];
		}

		if (prepared.GetNamedParameterMap().count(duckdb::Identifier(duckdb::to_string(i + 1))) == 0) {
			continue;
		}

		if (pg_param->isnull) {
			duckdb_param = duckdb::Value();
		} else if (OidIsValid(pg_param->ptype)) {
			duckdb_param = pgddb::ConvertPostgresParameterToDuckValue(pg_param->value, pg_param->ptype);
		} else {
			std::ostringstream oss;
			oss << "parameter '" << i << "' has an invalid type (" << pg_param->ptype << ") during query execution";
			throw duckdb::Exception(duckdb::ExceptionType::EXECUTOR, oss.str().c_str());
		}
		named_values[duckdb::Identifier(duckdb::to_string(i + 1))] = duckdb::BoundParameterData(duckdb_param);
	}

	// Streaming a result that reads a Postgres table races on PG resources (e.g. CTAS); force full materialization.
	bool allow_stream_result = !pgddb::ContainsPostgresTable((Node *)state->query, NULL);
	auto pending = prepared.Submit(named_values);
	if (pending->HasError()) {
		return pending->ThrowError();
	}
	if (!allow_stream_result) {
		pending->Materialize();
	}

	auto execution_result = duckdb::QueryResultState::NOT_READY;
	while (true) {
		execution_result = pending->ExecuteTask();
		if (allow_stream_result ? duckdb::IsObservable(execution_result) : duckdb::IsTerminal(execution_result)) {
			break;
		}

		if (execution_result == duckdb::QueryResultState::NO_TASKS_AVAILABLE) {
			// Postgres code that ran on a DuckDB thread can have left all signals blocked on the main thread,
			// which DuckDB threads wait on (e.g. to learn that parallel workers finished).
			pgddb::ThreadSignalUnblockGuard::UnblockMainThread();
		}

		// Postgres does not get to check for interrupts while DuckDB executes the query.
		if (pgddb::pg::QueryInterruptPending(true)) {
			auto &connection = state->duckdb_connection;
			connection->Interrupt();
			auto &executor = duckdb::Executor::Get(*connection->context);
			executor.CancelTasks();

			try {
				// Eagerly drain pending tasks: the "Query cancelled" throw below runs
				// PostgresTableReader destructors that touch PG; an exception during that
				// unwind is UB and crashes the process.
				do {
					execution_result = pending->ExecuteTask();
				} while (!duckdb::IsTerminal(execution_result) &&
				         execution_result != duckdb::QueryResultState::NO_TASKS_AVAILABLE);

				pending->Close();
			} catch (std::exception &ex) {
			}
			pending.reset();
			// The query is gone; its interrupt must not hit what runs before the next query.
			connection->context->ClearInterrupt();
			// Raises the Postgres error of the interrupt, which tells why the query was cancelled. A
			// termination exits the process there.
			ThrowQueryInterrupt("ExecuteQuery");
		}
	}

	if (execution_result == duckdb::QueryResultState::EXECUTION_ERROR) {
		return pending->ThrowError();
	}

	state->column_count = pending->ColumnCount();
	if (allow_stream_result) {
		state->query_stream = duckdb::make_uniq<duckdb::QueryResultStream<>>(std::move(pending));
	} else {
		state->query_results = std::move(pending);
	}
	state->is_executed = true;
}

/*
 * Holds off query cancel interrupts while DuckDB executes the query or we convert or clean up its results; a
 * cancel is detected by polling instead (see pg::QueryInterruptPending). Scoped to our own callbacks, not held
 * from Begin to End: in between Postgres runs our parent nodes (e.g. ModifyTable), which must be able to
 * process interrupts and sometimes assert that they can.
 */
struct CancelInterruptsHoldoffGuard {
	CancelInterruptsHoldoffGuard() {
		HOLD_CANCEL_INTERRUPTS();
	}

	~CancelInterruptsHoldoffGuard() {
		// A Postgres error caught below us (errfinish) resets the count to 0.
		if (QueryCancelHoldoffCount > 0) {
			RESUME_CANCEL_INTERRUPTS();
		}
	}

	CancelInterruptsHoldoffGuard(const CancelInterruptsHoldoffGuard &) = delete;
	CancelInterruptsHoldoffGuard &operator=(const CancelInterruptsHoldoffGuard &) = delete;
};

static TupleTableSlot *
Duckdb_ExecCustomScan_Cpp(CustomScanState *node) {
	CancelInterruptsHoldoffGuard cancel_holdoff_guard;
	DuckdbScanState *duckdb_scan_state = (DuckdbScanState *)node;
	ProjectionInfo *proj_info = duckdb_scan_state->css.ss.ps.ps_ProjInfo;
	ExprContext *econtext = duckdb_scan_state->css.ss.ps.ps_ExprContext;
	try {
		TupleTableSlot *slot = duckdb_scan_state->css.ss.ss_ScanTupleSlot;
		MemoryContext old_context;

		if (ActivePortal && ActivePortal->commandTag == CMDTAG_EXPLAIN) {
			ExecClearTuple(slot);
			return slot;
		}

		bool already_executed = duckdb_scan_state->is_executed;
		if (!already_executed && duckdb_scan_state->remote_result) {
			auto &types = duckdb_scan_state->remote_result->Schema().types;
			CheckResultTypes(duckdb_scan_state, types);
			duckdb_scan_state->column_count = types.size();
			duckdb_scan_state->is_executed = true;
		} else if (!already_executed) {
			ExecuteQuery(duckdb_scan_state);

			// PG only sets es_processed via ModifyTable, which our CustomScan replaced.
			// DuckDB's DML result is (Count BIGINT): read it into es_processed and end the
			// scan, so the empty tuple means "no RETURNING rows".
			if (duckdb_scan_state->query->commandType != CMD_SELECT && !IsPostgresInsert(duckdb_scan_state->query)) {
				auto chunk = FetchChunk(duckdb_scan_state);
				uint64_t processed = 0;
				if (chunk && chunk->size() > 0 && chunk->ColumnCount() > 0) {
					try {
						processed = chunk->GetValue(0, 0).GetValue<uint64_t>();
					} catch (...) {
						// Result wasn't a single Count column; leave 0.
					}
				}
				// Closing an unfinished stream aborts the DuckDB transaction.
				while (chunk && chunk->size() > 0) {
					chunk = FetchChunk(duckdb_scan_state);
				}
				duckdb_scan_state->css.ss.ps.state->es_processed = processed;
				MemoryContextReset(duckdb_scan_state->css.ss.ps.ps_ExprContext->ecxt_per_tuple_memory);
				ExecClearTuple(slot);
				return slot;
			}
		}

		if (duckdb_scan_state->fetch_next) {
			duckdb_scan_state->current_data_chunk = FetchChunk(duckdb_scan_state);
			duckdb_scan_state->current_row = 0;
			duckdb_scan_state->fetch_next = false;
			if (!duckdb_scan_state->current_data_chunk || duckdb_scan_state->current_data_chunk->size() == 0) {
				MemoryContextReset(duckdb_scan_state->css.ss.ps.ps_ExprContext->ecxt_per_tuple_memory);
				ExecClearTuple(slot);
				return slot;
			}
		}

		MemoryContextReset(duckdb_scan_state->css.ss.ps.ps_ExprContext->ecxt_per_tuple_memory);
		ExecClearTuple(slot);

		old_context = MemoryContextSwitchTo(duckdb_scan_state->css.ss.ps.ps_ExprContext->ecxt_per_tuple_memory);

		for (idx_t col = 0; col < duckdb_scan_state->column_count; col++) {
			// FIXME: we should not use the Value API here, it's complicating the LIST conversion logic
			auto value = duckdb_scan_state->current_data_chunk->GetValue(col, duckdb_scan_state->current_row);
			if (value.IsNull()) {
				slot->tts_isnull[col] = true;
			} else {
				slot->tts_isnull[col] = false;
				if (!pgddb::ConvertDuckToPostgresValue(slot, value, col)) {
					throw duckdb::ConversionException("Value conversion failed");
				}
			}
		}

		MemoryContextSwitchTo(old_context);

		duckdb_scan_state->current_row++;
		if (duckdb_scan_state->current_row >= duckdb_scan_state->current_data_chunk->size()) {
			duckdb_scan_state->current_data_chunk.reset();
			duckdb_scan_state->fetch_next = true;
		}

		ExecStoreVirtualTuple(slot);
		if (proj_info) {
			econtext->ecxt_scantuple = slot;
			return ExecProject(proj_info);
		}
		return slot;
	} catch (std::exception &ex) {
		// Clean up only on error; on success the DuckDB objects must survive for
		// the next ExecCustomScan call, and EndCustomScan does the final cleanup.
		CleanupDuckdbScanState(duckdb_scan_state);
		throw;
	}
}

static TupleTableSlot *
Duckdb_ExecCustomScan(CustomScanState *node) {
	return InvokeCPPFunc(Duckdb_ExecCustomScan_Cpp, node);
}

static void
Duckdb_EndCustomScan_Cpp(CustomScanState *node) {
	CancelInterruptsHoldoffGuard cancel_holdoff_guard;
	DuckdbScanState *duckdb_scan_state = (DuckdbScanState *)node;
	CleanupDuckdbScanState(duckdb_scan_state);
}

void
Duckdb_EndCustomScan(CustomScanState *node) {
	InvokeCPPFunc(Duckdb_EndCustomScan_Cpp, node);
}

void
Duckdb_ReScanCustomScan(CustomScanState * /*node*/) {
}

static void
Duckdb_ExplainCustomScan_Cpp(CustomScanState *node, ExplainState *es) {
	CancelInterruptsHoldoffGuard cancel_holdoff_guard;
	// XXX: ExplainOneQueryHook does not run for EXPLAIN EXECUTE, so set these here too.
	// It runs too late to affect the DuckDB query but keeps the code below from crashing
	// (and a second EXPLAIN EXECUTE then shows the intended output).
	explain_analyze = pgddb::pg::IsExplainAnalyze(es);
	explain_format = pgddb::pg::DuckdbExplainFormat(es);

	DuckdbScanState *duckdb_scan_state = (DuckdbScanState *)node;
	// Outside EXPLAIN (e.g. auto_explain) the prepared query is the real one and already ran.
	if (!duckdb_scan_state->is_explain_query) {
		return;
	}
	if (!duckdb_scan_state->remote_result) {
		ExecuteQuery(duckdb_scan_state);
	}

	auto chunk = FetchChunk(duckdb_scan_state);
	if (!chunk || chunk->size() == 0) {
		return;
	}

	/* Is it safe to hardcode this as result of DuckDB explain? */
	auto value = chunk->GetValue(1, 0).GetValue<duckdb::string>();

	/* Fully consume the stream */
	do {
		chunk = FetchChunk(duckdb_scan_state);
	} while (chunk && chunk->size() > 0);

	std::ostringstream explain_output;
	explain_output << "\n\n" << value << "\n";
	if (NEED_JSON_PLAN(explain_format)) {

		if (linitial_int(es->grouping_stack) != 0)
			appendStringInfoChar(es->str, ',');
		else
			linitial_int(es->grouping_stack) = 1;
		appendStringInfoChar(es->str, '\n');
		appendStringInfoSpaces(es->str, es->indent * 2);
		appendStringInfoString(es->str, "\"DuckDB Execution Plan\": ");
		formatDuckDbPlanForPG(value.c_str(), es);
	} else
		pgddb::pg::ExplainPropertyText("DuckDB Execution Plan", explain_output.str().c_str(), es);
}

static inline void
formatDuckDbPlanForPG(const char *duckdb_plan, ExplainState *es) {
	const char *ptr = duckdb_plan;
	while (*ptr != '\0') {
		appendStringInfoChar(es->str, *ptr);
		if (*ptr == '\n') {
			appendStringInfoSpaces(es->str, es->indent * 2);
		}

		ptr++;
	}
}

void
Duckdb_ExplainCustomScan(CustomScanState *node, List * /*ancestors*/, ExplainState *es) {
	InvokeCPPFunc(Duckdb_ExplainCustomScan_Cpp, node, es);
}

void
InitNode(const char *custom_scan_name) {
	memset(&scan_methods, 0, sizeof(scan_methods));
	scan_methods.CustomName = custom_scan_name;
	scan_methods.CreateCustomScanState = Duckdb_CreateCustomScanState;
	RegisterCustomScanMethods(&scan_methods);

	memset(&scan_exec_methods, 0, sizeof(scan_exec_methods));
	scan_exec_methods.CustomName = custom_scan_name;

	scan_exec_methods.BeginCustomScan = Duckdb_BeginCustomScan;
	scan_exec_methods.ExecCustomScan = Duckdb_ExecCustomScan;
	scan_exec_methods.EndCustomScan = Duckdb_EndCustomScan;
	scan_exec_methods.ReScanCustomScan = Duckdb_ReScanCustomScan;

	scan_exec_methods.EstimateDSMCustomScan = NULL;
	scan_exec_methods.InitializeDSMCustomScan = NULL;
	scan_exec_methods.ReInitializeDSMCustomScan = NULL;
	scan_exec_methods.InitializeWorkerCustomScan = NULL;
	scan_exec_methods.ShutdownCustomScan = NULL;

	scan_exec_methods.ExplainCustomScan = Duckdb_ExplainCustomScan;
}

} // namespace pgddb
