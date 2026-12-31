#pragma once

#include <cstddef>

#include "pgducklake/pg/declarations.hpp"

namespace pgducklake {

struct ParamInfo {
	int param_id;
	Oid param_type;
	Oid element_type;
};

struct DirectInsertContext {
	Oid target_table_oid;
	uint64_t table_id;
	uint64_t schema_version;
	List *param_infos;      // List of ParamInfo*
	List *target_col_names; // List of char*
	List *target_col_types; // List of Oid
};

// Returns true for an INSERT targeting a DuckLake table after recursively
// enforcing PostgreSQL permissions and rejecting semantics neither writer preserves.
bool CheckDucklakeInsertSafety(Query *parse);

// DuckDB cannot bind PostgreSQL parameters in UNNEST. Reject before handing an
// unmatched native shape to DuckDB.
void RejectParameterizedUnnestFallback(Query *parse);

PlannedStmt *TryCreateDirectInsertPlan(Query *parse);

// The plan node of TryCreateDirectInsertPlan; its custom_private ends with the INSERT's Query.
extern CustomScanMethods direct_insert_scan_methods;
void RegisterDirectInsertNode();

// Outcome counters in shared memory. Init runs with AddinShmemInitLock held.
size_t DirectInsertStatsShmemSize();
void DirectInsertStatsShmemInit();

// Must be called on DuckDB recycle: table_id/schema_version may change.
void ResetDirectInsertCaches();

// Outcome counters (pattern x reason); gated queries are filtered earlier and never counted.
enum DirectInsertPattern {
	DI_PAT_MATCHED_UNNEST = 0,
	DI_PAT_MATCHED_VALUES,
	DI_PAT_UNMATCHED,
	DI_PAT_NUM,
};

enum DirectInsertReason {
	DI_R_OK = 0,
	DI_R_INVALID_RTE,
	DI_R_NO_INLINED_TABLE,
	DI_R_SCHEMA_VERSION_MISMATCH,
	DI_R_COL_TYPES_UNSUPPORTED,
	DI_R_GREATER_THAN_LIMIT,
	DI_R_UNSUPPORTED_INSERT_SHAPE,
	DI_R_RETRY,
	DI_R_NUM,
};

// Safe to call from any backend after ShmemStartup ran.
void DirectInsertStatsBump(DirectInsertPattern pattern, DirectInsertReason reason);

void DirectInsertStatsReset();

uint64_t DirectInsertStatsRead(DirectInsertPattern pattern, DirectInsertReason reason);

// Snapshots the whole matrix under one spinlock acquisition.
void DirectInsertStatsReadAll(uint64_t out[DI_PAT_NUM][DI_R_NUM]);

const char *DirectInsertPatternName(DirectInsertPattern pattern);
const char *DirectInsertReasonName(DirectInsertReason reason);

} // namespace pgducklake
