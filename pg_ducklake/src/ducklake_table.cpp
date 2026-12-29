/*
 * ducklake_table.cpp -- DuckLake table AM, DDL-to-DuckDB triggers, and
 * snapshot sync between ducklake metadata and pg_class.
 */

#include "pgducklake/catalog_sync.hpp"
#include "pgducklake/constants.hpp"
#include "pgducklake/create_options.hpp"
#include "pgducklake/duckdb_manager.hpp"
#include "pgducklake/ducklake_table.hpp"
#include "pgducklake/volatile_buffer.hpp"
#include "pgducklake/ducklake_types.hpp"
#include "pgducklake/guc.hpp"
#include "pgducklake/metadata_schema.hpp"

#include <string>
#include <vector>

#include "pgddb/pgddb_table_am.hpp"

#include <common/ducklake_types.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry.hpp>
#include <duckdb/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <duckdb/catalog/entry_lookup_info.hpp>
#include <duckdb/common/string_util.hpp>
#include <duckdb/parser/keyword_helper.hpp>
#include <duckdb/planner/logical_operator.hpp>

#include "pgddb/utility/cpp_wrapper.hpp"
#include "pgddb/utility/spi_guard.hpp"

extern "C" {
#include "postgres.h"

#include "access/heapam.h"
#include "access/relation.h"
#include "access/tableam.h"
#include "catalog/index.h"
#include "catalog/namespace.h"
#include "catalog/pg_am.h"
#include "commands/defrem.h"
#include "commands/event_trigger.h"
#include "commands/extension.h"
#include "commands/vacuum.h"
#include "executor/spi.h"
#include "executor/tuptable.h"
#include "fmgr.h"
#include "nodes/value.h"
#include "tcop/deparse_utility.h"
#include "utils/builtins.h"
#include "utils/elog.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/syscache.h"

#include "pgddb/pgddb_ruleutils.h"
}

extern "C" {

#define NOT_IMPLEMENTED()                                                                                              \
	ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("ducklake does not implement %s", __func__)))

PG_FUNCTION_INFO_V1(ducklake_am_handler);

static const TupleTableSlotOps *
ducklake_slot_callbacks(Relation /*relation*/) {
	/* Minimal tuple slot only, so that ANALYZE does not fail. */
	return &TTSOpsMinimalTuple;
}

typedef struct DuckdbScanDescData {
	TableScanDescData rs_base;

} DuckdbScanDescData;
typedef struct DuckdbScanDescData *DuckdbScanDesc;

static TableScanDesc
duckdb_scan_begin(Relation relation, Snapshot snapshot, int nkeys, ScanKey /*key*/, ParallelTableScanDesc parallel_scan,
                  uint32 flags) {
	DuckdbScanDesc scan = (DuckdbScanDesc)palloc(sizeof(DuckdbScanDescData));

	scan->rs_base.rs_rd = relation;
	scan->rs_base.rs_snapshot = snapshot;
	scan->rs_base.rs_nkeys = nkeys;
	scan->rs_base.rs_flags = flags;
	scan->rs_base.rs_parallel = parallel_scan;

	return (TableScanDesc)scan;
}

static void
duckdb_scan_end(TableScanDesc sscan) {
	DuckdbScanDesc scan = (DuckdbScanDesc)sscan;

	pfree(scan);
}

static void
duckdb_scan_rescan(TableScanDesc /*sscan*/, ScanKey /*key*/, bool /*set_params*/, bool /*allow_strat*/,
                   bool /*allow_sync*/, bool /*allow_pagemode*/) {
	NOT_IMPLEMENTED();
}

static bool
duckdb_scan_getnextslot(TableScanDesc /*sscan*/, ScanDirection /*direction*/, TupleTableSlot *slot) {
	// Only PG-internal scans reach here (user SELECTs go through the planner hook);
	// treat the table as empty since row data lives in DuckLake, not the PG heap.
	ExecClearTuple(slot);
	return false;
}

static IndexFetchTableData *
#if PG_VERSION_NUM >= 190000
duckdb_index_fetch_begin(Relation /*rel*/, uint32 /*flags*/) {
#else
duckdb_index_fetch_begin(Relation /*rel*/) {
#endif
	NOT_IMPLEMENTED();
}

static void
duckdb_index_fetch_reset(IndexFetchTableData * /*scan*/) {
	NOT_IMPLEMENTED();
}

static void
duckdb_index_fetch_end(IndexFetchTableData * /*scan*/) {
	NOT_IMPLEMENTED();
}

static bool
duckdb_index_fetch_tuple(struct IndexFetchTableData * /*scan*/, ItemPointer /*tid*/, Snapshot /*snapshot*/,
                         TupleTableSlot * /*slot*/, bool * /*call_again*/, bool * /*all_dead*/) {
	NOT_IMPLEMENTED();
}

static bool
duckdb_fetch_row_version(Relation /*relation*/, ItemPointer /*tid*/, Snapshot /*snapshot*/, TupleTableSlot * /*slot*/) {
	NOT_IMPLEMENTED();
}

static void
duckdb_get_latest_tid(TableScanDesc /*sscan*/, ItemPointer /*tid*/) {
	NOT_IMPLEMENTED();
}

static bool
duckdb_tuple_tid_valid(TableScanDesc /*scan*/, ItemPointer /*tid*/) {
	NOT_IMPLEMENTED();
}

static bool
duckdb_tuple_satisfies_snapshot(Relation /*rel*/, TupleTableSlot * /*slot*/, Snapshot /*snapshot*/) {
	NOT_IMPLEMENTED();
}

static TransactionId
duckdb_index_delete_tuples(Relation /*rel*/, TM_IndexDeleteOp * /*delstate*/) {
	NOT_IMPLEMENTED();
}

static void
#if PG_VERSION_NUM >= 190000
duckdb_tuple_insert(Relation /*relation*/, TupleTableSlot * /*slot*/, CommandId /*cid*/, uint32 /*options*/,
                    BulkInsertState /*bistate*/) {
#else
duckdb_tuple_insert(Relation /*relation*/, TupleTableSlot * /*slot*/, CommandId /*cid*/, int /*options*/,
                    BulkInsertState /*bistate*/) {
#endif
	/* No-op: CTAS data goes through the DDL trigger, INSERTs through pg_duckdb's path. */
}

static void
#if PG_VERSION_NUM >= 190000
duckdb_tuple_insert_speculative(Relation /*relation*/, TupleTableSlot * /*slot*/, CommandId /*cid*/, uint32 /*options*/,
                                BulkInsertState /*bistate*/, uint32 /*specToken*/) {
#else
duckdb_tuple_insert_speculative(Relation /*relation*/, TupleTableSlot * /*slot*/, CommandId /*cid*/, int /*options*/,
                                BulkInsertState /*bistate*/, uint32 /*specToken*/) {
#endif
	NOT_IMPLEMENTED();
}

static void
duckdb_tuple_complete_speculative(Relation /*relation*/, TupleTableSlot * /*slot*/, uint32 /*spekToken*/,
                                  bool /*succeeded*/) {
	NOT_IMPLEMENTED();
}

static void
#if PG_VERSION_NUM >= 190000
duckdb_multi_insert(Relation /*relation*/, TupleTableSlot ** /*slots*/, int /*ntuples*/, CommandId /*cid*/,
                    uint32 /*options*/, BulkInsertState /*bistate*/) {
#else
duckdb_multi_insert(Relation /*relation*/, TupleTableSlot ** /*slots*/, int /*ntuples*/, CommandId /*cid*/,
                    int /*options*/, BulkInsertState /*bistate*/) {
#endif
	/* No-op: see duckdb_tuple_insert */
}

#if PG_VERSION_NUM >= 190000

static TM_Result
duckdb_tuple_delete(Relation /*relation*/, ItemPointer /*tid*/, CommandId /*cid*/, uint32 /*options*/,
                    Snapshot /*snapshot*/, Snapshot /*crosscheck*/, bool /*wait*/, TM_FailureData * /*tmfd*/) {
	NOT_IMPLEMENTED();
}

#else

static TM_Result
duckdb_tuple_delete(Relation /*relation*/, ItemPointer /*tid*/, CommandId /*cid*/, Snapshot /*snapshot*/,
                    Snapshot /*crosscheck*/, bool /*wait*/, TM_FailureData * /*tmfd*/, bool /*changingPart*/) {
	NOT_IMPLEMENTED();
}

#endif

#if PG_VERSION_NUM >= 190000

static TM_Result
duckdb_tuple_update(Relation /*relation*/, ItemPointer /*otid*/, TupleTableSlot * /*slot*/, CommandId /*cid*/,
                    uint32 /*options*/, Snapshot /*snapshot*/, Snapshot /*crosscheck*/, bool /*wait*/,
                    TM_FailureData * /*tmfd*/, LockTupleMode * /*lockmode*/, TU_UpdateIndexes * /*update_indexes*/) {
	NOT_IMPLEMENTED();
}

#elif PG_VERSION_NUM >= 160000

static TM_Result
duckdb_tuple_update(Relation /*relation*/, ItemPointer /*otid*/, TupleTableSlot * /*slot*/, CommandId /*cid*/,
                    Snapshot /*snapshot*/, Snapshot /*crosscheck*/, bool /*wait*/, TM_FailureData * /*tmfd*/,
                    LockTupleMode * /*lockmode*/, TU_UpdateIndexes * /*update_indexes*/) {
	NOT_IMPLEMENTED();
}

#else

static TM_Result
duckdb_tuple_update(Relation /*rel*/, ItemPointer /*otid*/, TupleTableSlot * /*slot*/, CommandId /*cid*/,
                    Snapshot /*snapshot*/, Snapshot /*crosscheck*/, bool /*wait*/, TM_FailureData * /*tmfd*/,
                    LockTupleMode * /*lockmode*/, bool * /*update_indexes*/) {
	NOT_IMPLEMENTED();
}

#endif

static TM_Result
duckdb_tuple_lock(Relation /*relation*/, ItemPointer /*tid*/, Snapshot /*snapshot*/, TupleTableSlot * /*slot*/,
                  CommandId /*cid*/, LockTupleMode /*mode*/, LockWaitPolicy /*wait_policy*/, uint8 /*flags*/,
                  TM_FailureData * /*tmfd*/) {
	NOT_IMPLEMENTED();
}

static void
#if PG_VERSION_NUM >= 190000
duckdb_finish_bulk_insert(Relation /*relation*/, uint32 /*options*/) {
#else
duckdb_finish_bulk_insert(Relation /*relation*/, int /*options*/) {
#endif
	/* No-op */
}

/* Truncates via a DuckDB TRUNCATE, tied to the current transaction. */
static void
TruncateDuckLakeTable_Cpp(Oid relid) {
	std::string truncate_ddl = std::string("TRUNCATE ") + pgddb_relation_name(relid);
	elog(DEBUG1, "Truncating DuckLake table: %s", truncate_ddl.c_str());
	pgducklake::DuckDBQueryOrThrow(truncate_ddl);
	pgducklake::TruncateVolatileBuffer(relid);
}

/* Table AM callbacks are plain PG frames; convert DuckDB exceptions to PG ERRORs. */
static void
TruncateDuckLakeTable(Oid relid) {
	InvokeCPPFunc(TruncateDuckLakeTable_Cpp, relid);
}

#if PG_VERSION_NUM >= 160000

static void
duckdb_relation_set_new_filelocator(Relation rel, const RelFileLocator * /*newrnode*/, char /*persistence*/,
                                    TransactionId * /*freezeXid*/, MultiXactId * /*minmulti*/) {
	HeapTuple tp = SearchSysCache1(RELOID, ObjectIdGetDatum(rel->rd_id));
	if (!HeapTupleIsValid(tp)) {
		/* No-op: the table is created in DuckDB later by duckdb_create_table_trigger. */
		return;
	}
	ReleaseSysCache(tp);
	TruncateDuckLakeTable(rel->rd_id);
}

#else

static void
duckdb_relation_set_new_filenode(Relation rel, const RelFileNode * /*newrnode*/, char /*persistence*/,
                                 TransactionId * /*freezeXid*/, MultiXactId * /*minmulti*/) {
	HeapTuple tp = SearchSysCache1(RELOID, ObjectIdGetDatum(rel->rd_id));
	if (!HeapTupleIsValid(tp)) {
		/* No-op: the table is created in DuckDB later by duckdb_create_table_trigger. */
		return;
	}
	ReleaseSysCache(tp);
	TruncateDuckLakeTable(rel->rd_id);
}

#endif

static void
duckdb_relation_nontransactional_truncate(Relation rel) {
	TruncateDuckLakeTable(rel->rd_id);
}

#if PG_VERSION_NUM >= 160000

static void
duckdb_copy_data(Relation /*rel*/, const RelFileLocator * /*newrnode*/) {
	NOT_IMPLEMENTED();
}

#else

static void
duckdb_copy_data(Relation /*rel*/, const RelFileNode * /*newrnode*/) {
	NOT_IMPLEMENTED();
}

#endif

#if PG_VERSION_NUM >= 190000
static void
duckdb_copy_for_cluster(Relation /*OldTable*/, Relation /*NewTable*/, Relation /*OldIndex*/, bool /*use_sort*/,
                        TransactionId /*OldestXmin*/, Snapshot /*snapshot*/, TransactionId * /*xid_cutoff*/,
                        MultiXactId * /*multi_cutoff*/, double * /*num_tuples*/, double * /*tups_vacuumed*/,
                        double * /*tups_recently_dead*/) {
	NOT_IMPLEMENTED();
}
#else
static void
duckdb_copy_for_cluster(Relation /*OldTable*/, Relation /*NewTable*/, Relation /*OldIndex*/, bool /*use_sort*/,
                        TransactionId /*OldestXmin*/, TransactionId * /*xid_cutoff*/, MultiXactId * /*multi_cutoff*/,
                        double * /*num_tuples*/, double * /*tups_vacuumed*/, double * /*tups_recently_dead*/) {
	NOT_IMPLEMENTED();
}
#endif

#if PG_VERSION_NUM >= 190000
static void
duckdb_vacuum(Relation /*onerel*/, const VacuumParams * /*params*/, BufferAccessStrategy /*bstrategy*/) {
	/* Maintenance is handled by the ducklake maintenance background worker. */
}
#else
static void
duckdb_vacuum(Relation /*onerel*/, VacuumParams * /*params*/, BufferAccessStrategy /*bstrategy*/) {
	/* Maintenance is handled by the ducklake maintenance background worker. */
}
#endif

#if PG_VERSION_NUM >= 170000

static bool
duckdb_scan_analyze_next_block(TableScanDesc /*scan*/, ReadStream * /*stream*/) {
	/* no data in postgres, so no point to analyze next block */
	return false;
}

#else

static bool
duckdb_scan_analyze_next_block(TableScanDesc /*scan*/, BlockNumber /*blockno*/, BufferAccessStrategy /*bstrategy*/) {
	/* no data in postgres, so no point to analyze next block */
	return false;
}
#endif

#if PG_VERSION_NUM >= 190000
static bool
duckdb_scan_analyze_next_tuple(TableScanDesc /*scan*/, double * /*liverows*/, double * /*deadrows*/,
                               TupleTableSlot * /*slot*/) {
	NOT_IMPLEMENTED();
}
#else
static bool
duckdb_scan_analyze_next_tuple(TableScanDesc /*scan*/, TransactionId /*OldestXmin*/, double * /*liverows*/,
                               double * /*deadrows*/, TupleTableSlot * /*slot*/) {
	NOT_IMPLEMENTED();
}
#endif

static double
duckdb_index_build_range_scan(Relation /*tableRelation*/, Relation /*indexRelation*/, IndexInfo * /*indexInfo*/,
                              bool /*allow_sync*/, bool /*anyvisible*/, bool /*progress*/,
                              BlockNumber /*start_blockno*/, BlockNumber /*numblocks*/, IndexBuildCallback /*callback*/,
                              void * /*callback_state*/, TableScanDesc /*scan*/) {
	// PG-internal index builds treat the table as empty; metadata syncs via the DDL trigger.
	return 0;
}

static void
duckdb_index_validate_scan(Relation /*tableRelation*/, Relation /*indexRelation*/, IndexInfo * /*indexInfo*/,
                           Snapshot /*snapshot*/, ValidateIndexState * /*state*/) {
	NOT_IMPLEMENTED();
}

static uint64
duckdb_relation_size(Relation /*rel*/, ForkNumber /*forkNumber*/) {
	return 0;
}

static bool
duckdb_relation_needs_toast_table(Relation /*rel*/) {

	/* we don't need toast, because everything is stored in duckdb */
	return false;
}

static void
duckdb_estimate_rel_size(Relation /*rel*/, int32 *attr_widths, BlockNumber *pages, double *tuples, double *allvisfrac) {
	/* no data available */
	if (attr_widths)
		*attr_widths = 0;
	if (pages)
		*pages = 0;
	if (tuples)
		*tuples = 0;
	if (allvisfrac)
		*allvisfrac = 0;
}

#if PG_VERSION_NUM >= 180000

static bool
duckdb_scan_bitmap_next_tuple(TableScanDesc /*scan*/, TupleTableSlot * /*slot*/, bool * /*recheck*/,
                              uint64 * /*lossy_pages*/, uint64 * /*exact_pages*/) {
	NOT_IMPLEMENTED();
}

#else

static bool
duckdb_scan_bitmap_next_block(TableScanDesc /*scan*/, TBMIterateResult * /*tbmres*/) {
	NOT_IMPLEMENTED();
}

static bool
duckdb_scan_bitmap_next_tuple(TableScanDesc /*scan*/, TBMIterateResult * /*tbmres*/, TupleTableSlot * /*slot*/) {
	NOT_IMPLEMENTED();
}

#endif

static bool
duckdb_scan_sample_next_block(TableScanDesc /*scan*/, SampleScanState * /*scanstate*/) {
	NOT_IMPLEMENTED();
}

static bool
duckdb_scan_sample_next_tuple(TableScanDesc /*scan*/, SampleScanState * /*scanstate*/, TupleTableSlot * /*slot*/) {
	NOT_IMPLEMENTED();
}

static const TableAmRoutine ducklake_methods = {.type = T_TableAmRoutine,

                                                .slot_callbacks = ducklake_slot_callbacks,

                                                .scan_begin = duckdb_scan_begin,
                                                .scan_end = duckdb_scan_end,
                                                .scan_rescan = duckdb_scan_rescan,
                                                .scan_getnextslot = duckdb_scan_getnextslot,

                                                /* optional callbacks */
                                                .scan_set_tidrange = NULL,
                                                .scan_getnextslot_tidrange = NULL,

                                                .parallelscan_estimate = table_block_parallelscan_estimate,
                                                .parallelscan_initialize = table_block_parallelscan_initialize,
                                                .parallelscan_reinitialize = table_block_parallelscan_reinitialize,

                                                .index_fetch_begin = duckdb_index_fetch_begin,
                                                .index_fetch_reset = duckdb_index_fetch_reset,
                                                .index_fetch_end = duckdb_index_fetch_end,
                                                .index_fetch_tuple = duckdb_index_fetch_tuple,

                                                .tuple_fetch_row_version = duckdb_fetch_row_version,
                                                .tuple_tid_valid = duckdb_tuple_tid_valid,
                                                .tuple_get_latest_tid = duckdb_get_latest_tid,
                                                .tuple_satisfies_snapshot = duckdb_tuple_satisfies_snapshot,
                                                .index_delete_tuples = duckdb_index_delete_tuples,

                                                .tuple_insert = duckdb_tuple_insert,
                                                .tuple_insert_speculative = duckdb_tuple_insert_speculative,
                                                .tuple_complete_speculative = duckdb_tuple_complete_speculative,
                                                .multi_insert = duckdb_multi_insert,
                                                .tuple_delete = duckdb_tuple_delete,
                                                .tuple_update = duckdb_tuple_update,
                                                .tuple_lock = duckdb_tuple_lock,
                                                .finish_bulk_insert = duckdb_finish_bulk_insert,

#if PG_VERSION_NUM >= 160000
                                                .relation_set_new_filelocator = duckdb_relation_set_new_filelocator,
#else
                                                .relation_set_new_filenode = duckdb_relation_set_new_filenode,
#endif
                                                .relation_nontransactional_truncate =
                                                    duckdb_relation_nontransactional_truncate,
                                                .relation_copy_data = duckdb_copy_data,
                                                .relation_copy_for_cluster = duckdb_copy_for_cluster,
                                                .relation_vacuum = duckdb_vacuum,
                                                .scan_analyze_next_block = duckdb_scan_analyze_next_block,
                                                .scan_analyze_next_tuple = duckdb_scan_analyze_next_tuple,
                                                .index_build_range_scan = duckdb_index_build_range_scan,
                                                .index_validate_scan = duckdb_index_validate_scan,

                                                .relation_size = duckdb_relation_size,
                                                .relation_needs_toast_table = duckdb_relation_needs_toast_table,
                                                /* can be null because relation_needs_toast_table returns false */
                                                .relation_toast_am = NULL,
                                                .relation_fetch_toast_slice = NULL,

                                                .relation_estimate_size = duckdb_estimate_rel_size,
#if PG_VERSION_NUM < 180000
                                                .scan_bitmap_next_block = duckdb_scan_bitmap_next_block,
#endif
                                                .scan_bitmap_next_tuple = duckdb_scan_bitmap_next_tuple,
                                                .scan_sample_next_block = duckdb_scan_sample_next_block,
                                                .scan_sample_next_tuple = duckdb_scan_sample_next_tuple};

Datum
ducklake_am_handler(FunctionCallInfo /*funcinfo*/) {
	PG_RETURN_POINTER(&ducklake_methods);
}

DECLARE_PG_FUNCTION(ducklake_create_table_trigger) {
	if (pgducklake::syncing_from_metadata)
		PG_RETURN_NULL();

	if (!CALLED_AS_EVENT_TRIGGER(fcinfo))
		elog(ERROR, "not fired by event trigger manager");

	EventTriggerData *trigger_data = (EventTriggerData *)fcinfo->context;
	Node *parsetree = trigger_data->parsetree;

	pgddb::SPIGuard<true> spi_guard;
	SetConfigOption("search_path", "pg_catalog, pg_temp", PGC_USERSET, PGC_S_SESSION);
	SetConfigOption("duckdb.force_execution", "false", PGC_USERSET, PGC_S_SESSION);

	int ret = SPI_exec(R"(
		SELECT
		  DISTINCT objid AS relid,
		  pg_class.relpersistence = 't' AS is_temporary
		FROM pg_catalog.pg_event_trigger_ddl_commands() cmds
		JOIN pg_catalog.pg_class
		  ON cmds.objid = pg_class.oid
		WHERE cmds.object_type = 'table'
		  AND pg_class.relam = (SELECT oid FROM pg_am WHERE amname = 'ducklake')
		)",
	                   0);

	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_exec failed: error code %s", SPI_result_code_string(ret));

	auto is_ducklake_table = SPI_processed > 0;
	if (!is_ducklake_table) {
		/* Reject variant columns on non-ducklake tables */
		Oid variant_oid = pgducklake::VariantOid();
		if (OidIsValid(variant_oid)) {
			std::string check_sql = duckdb::StringUtil::Format(R"(
			SELECT 1
			FROM pg_catalog.pg_event_trigger_ddl_commands() cmds 
			JOIN pg_catalog.pg_attribute a
			  ON cmds.objid = a.attrelid 
			WHERE cmds.object_type = 'table' 
			  AND a.attnum > 0 AND NOT a.attisdropped 
			  AND a.atttypid = %u LIMIT 1
			)",
			                                                   variant_oid);
			ret = SPI_exec(check_sql.c_str(), 1);
			if (ret == SPI_OK_SELECT && SPI_processed > 0)
				ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				                errmsg(R"(ducklake.variant type can only be used with ducklake access method)")));
		}
		PG_RETURN_NULL();
	}

	if (SPI_processed != 1) {
		elog(ERROR, "Expected single table to be created, but found %llu",
		     static_cast<unsigned long long>(SPI_processed));
	}

	if (!IsA(parsetree, CreateStmt) && !IsA(parsetree, CreateTableAsStmt)) {
		ereport(ERROR,
		        (errcode(ERRCODE_INVALID_TABLE_DEFINITION), errmsg("Cannot create a DuckLake table this way, use "
		                                                           "CREATE TABLE or CREATE TABLE AS")));
	}

	HeapTuple tuple = SPI_tuptable->vals[0];
	bool isnull;
	Datum relid_datum = SPI_getbinval(tuple, SPI_tuptable->tupdesc, 1, &isnull);
	if (isnull) {
		elog(ERROR, "Expected relid to be returned, but found NULL");
	}

	Datum is_temporary_datum = SPI_getbinval(tuple, SPI_tuptable->tupdesc, 2, &isnull);
	if (isnull) {
		elog(ERROR, "Expected temporary boolean to be returned, but found NULL");
	}

	Oid relid = DatumGetObjectId(relid_datum);
	bool is_temporary = DatumGetBool(is_temporary_datum);

	if (is_temporary) {
		ereport(ERROR,
		        (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("temporary tables are not supported with ducklake "
		                                                        "access method")));
	}

	pgducklake::PendingCreateOptions pending = pgducklake::TakePendingCreateOptions();
	{
		// The WITH (ducklake.table_path) override wins for this CREATE; the guard
		// clears it (on success or error) before the CTAS INSERT runs below.
		pgducklake::TablePathOverrideGuard table_path_guard(pending);

		std::string create_table_ddl(pgducklake::Ruleutils().get_tabledef(relid));
		elog(DEBUG1, "Creating DuckLake table: %s", create_table_ddl.c_str());

		pgducklake::DuckDBQueryOrThrow(create_table_ddl);
	}

	if (IsA(parsetree, CreateTableAsStmt) && !pgducklake::ctas_skip_data) {
		/* ExecCreateTableAs sends its Query through PostgreSQL's destructive
		 * planner before ddl_command_end fires. The utility hook preserves the
		 * unplanned query specifically for this trigger. */
		Query *ctas_query = pgducklake::TakePendingCtasQuery();
		if (!ctas_query)
			elog(ERROR, "missing preserved Query for DuckLake CTAS");
		const char *ctas_query_string = pgddb_get_querydef(ctas_query);
		std::string insert_string = std::string("INSERT INTO ") + pgddb_relation_name(relid) + " " + ctas_query_string;

		elog(DEBUG1, "CTAS data population: %s", insert_string.c_str());

		pgducklake::DuckDBQueryOrThrow(insert_string);
	}

	if (pending.volatile_buffer)
		pgducklake::CreateVolatileBuffer(relid);

	PG_RETURN_NULL();
}

/*
 * ducklake_table rows are only written at PRE_COMMIT, so a table created
 * earlier in this transaction is invisible to the metadata lookup. DuckDB's
 * catalog does see it, but throws rather than returning null unless a DuckDB
 * transaction is open.
 */
static bool
DropTargetLivesInDuckDBCatalog(const char *schema_name, const char *table_name) {
	if (!pgducklake::DuckDBManager::IsInitialized())
		return false;

	auto *connection = pgducklake::DuckDBManager::Get().GetConnectionUnsafe();
	if (!connection || !connection->context->transaction.HasActiveTransaction())
		return false;

	auto &context = *connection->context;
	std::string schema_str(schema_name);
	std::string table_str(table_name);

	duckdb::EntryLookupInfo lookup(duckdb::CatalogType::TABLE_ENTRY,
	                               duckdb::QualifiedName(duckdb::Identifier(PGDUCKLAKE_DUCKDB_CATALOG),
	                                                     duckdb::Identifier(schema_str),
	                                                     duckdb::Identifier(table_str)));
	auto entry = duckdb::Catalog::GetEntry(context, lookup, duckdb::OnEntryNotFound::RETURN_NULL);

	/* DuckDB matches names case-insensitively, the metadata lookup does not --
	 * without this, dropping heap table "FOO" or "PUBLIC".foo destroys DuckLake
	 * table public.foo. */
	return entry && entry->name.GetIdentifierName() == table_str &&
	       entry->ParentSchema().name.GetIdentifierName() == schema_str;
}

DECLARE_PG_FUNCTION(ducklake_drop_table_trigger) {
	if (pgducklake::syncing_from_metadata)
		PG_RETURN_NULL();

	if (!CALLED_AS_EVENT_TRIGGER(fcinfo))
		elog(ERROR, "not fired by event trigger manager");

	pgddb::SPIGuard<true> spi_guard;
	SetConfigOption("search_path", "pg_catalog, pg_temp", PGC_USERSET, PGC_S_SESSION);
	pgducklake::ForgetDroppedVolatileBuffers();

	/* Can't use pg_class here: the tables are already dropped. */
	const char *metadata = pgducklake::MetadataSchemaIdentifier();
	int ret = SPI_exec(psprintf(R"(
		SELECT cmds.schema_name, cmds.object_name,
		       EXISTS (
		         SELECT 1
		         FROM %s.ducklake_table AS tbl
		         JOIN %s.ducklake_schema AS schema
		           ON tbl.schema_id = schema.schema_id
		         WHERE tbl.table_name = cmds.object_name
		           AND schema.schema_name = cmds.schema_name
		           AND tbl.end_snapshot IS NULL
		           AND schema.end_snapshot IS NULL
		       ) AS in_metadata
		FROM pg_catalog.pg_event_trigger_dropped_objects() cmds
		WHERE cmds.object_type = 'table'
		)",
	                            metadata, metadata),
	                   0);

	if (ret != SPI_OK_SELECT) {
		elog(ERROR, "SPI_exec failed: error code %s", SPI_result_code_string(ret));
	}

	for (uint64_t proc = 0; proc < SPI_processed; ++proc) {
		HeapTuple tuple = SPI_tuptable->vals[proc];

		char *schema_name = SPI_getvalue(tuple, SPI_tuptable->tupdesc, 1);
		char *table_name = SPI_getvalue(tuple, SPI_tuptable->tupdesc, 2);

		bool isnull;
		Datum in_metadata_datum = SPI_getbinval(tuple, SPI_tuptable->tupdesc, 3, &isnull);

		bool is_ducklake_table = !isnull && DatumGetBool(in_metadata_datum);
		if (!is_ducklake_table && !DropTargetLivesInDuckDBCatalog(schema_name, table_name))
			continue;

		std::string drop_ddl =
		    duckdb::StringUtil::Format("DROP TABLE IF EXISTS " PGDUCKLAKE_DUCKDB_CATALOG ".%s.%s",
		                               duckdb::SQLIdentifier(schema_name), duckdb::SQLIdentifier(table_name));

		elog(DEBUG1, "Dropping DuckLake table: %s", drop_ddl.c_str());

		pgducklake::DuckDBQueryOrThrow(drop_ddl);
	}

	PG_RETURN_NULL();
}

void
EnsureDuckLakeTable(Oid relid) {
	static Oid ducklake_am_oid = InvalidOid;
	if (!OidIsValid(ducklake_am_oid))
		ducklake_am_oid = get_am_oid("ducklake", false);

	Relation rel = relation_open(relid, AccessShareLock);
	Oid am_oid = rel->rd_rel->relam;
	relation_close(rel, AccessShareLock);

	if (am_oid != ducklake_am_oid)
		ereport(ERROR, (errcode(ERRCODE_WRONG_OBJECT_TYPE),
		                errmsg("table \"%s\" is not a DuckLake table", get_rel_name(relid))));
}

static const char *
AlterColumnName(const AlterTableCmd *cmd) {
	if (cmd->subtype == AT_AddColumn)
		return castNode(ColumnDef, cmd->def)->colname;
	if (cmd->subtype == AT_DropColumn)
		return cmd->name;
	return NULL;
}

static bool
SkippedMissingOkAlter(const AlterTableCmd *cmd, const CollectedCommand *collected) {
	if (!cmd->missing_ok || (cmd->subtype != AT_AddColumn && cmd->subtype != AT_DropColumn) || !collected ||
	    collected->type != SCT_AlterTable)
		return false;

	const char *column_name = AlterColumnName(cmd);
	ListCell *lc;
	foreach (lc, collected->d.alterTable.subcmds) {
		CollectedATSubcmd *subcmd = (CollectedATSubcmd *)lfirst(lc);
		if (!IsA(subcmd->parsetree, AlterTableCmd))
			continue;
		AlterTableCmd *executed = castNode(AlterTableCmd, subcmd->parsetree);
		const char *executed_name = AlterColumnName(executed);
		if (executed->subtype == cmd->subtype && column_name && executed_name &&
		    strcmp(column_name, executed_name) == 0)
			return !OidIsValid(subcmd->address.objectId);
	}
	return false;
}

/* PostgreSQL collects missing_ok ALTER subcommands even when their object
 * address is invalid because execution skipped them. Remove only those
 * subcommands before deparsing the DDL sent to DuckDB. */
static AlterTableStmt *
FilterSkippedMissingOkAlters(AlterTableStmt *stmt, const CollectedCommand *collected) {
	AlterTableStmt *filtered = (AlterTableStmt *)copyObjectImpl(stmt);
	List *cmds = NIL;
	foreach_node(AlterTableCmd, cmd, filtered->cmds) {
		if (!SkippedMissingOkAlter(cmd, collected))
			cmds = lappend(cmds, cmd);
	}
	filtered->cmds = cmds;
	return filtered;
}

DECLARE_PG_FUNCTION(ducklake_alter_table_trigger) {
	if (pgducklake::syncing_from_metadata)
		PG_RETURN_NULL();

	if (!CALLED_AS_EVENT_TRIGGER(fcinfo))
		elog(ERROR, "not fired by event trigger manager");

	EventTriggerData *trigger_data = (EventTriggerData *)fcinfo->context;
	Node *parsetree = trigger_data->parsetree;

	pgddb::SPIGuard<true> spi_guard;
	SetConfigOption("search_path", "pg_catalog, pg_temp", PGC_USERSET, PGC_S_SESSION);
	SetConfigOption("duckdb.force_execution", "false", PGC_USERSET, PGC_S_SESSION);

	int ret = SPI_exec(R"(
		SELECT DISTINCT ON (objid) objid AS relid, command
		FROM pg_catalog.pg_event_trigger_ddl_commands() cmds
		JOIN pg_catalog.pg_class
		  ON cmds.objid = pg_class.oid
		WHERE cmds.object_type IN ('table', 'table column')
		  AND pg_class.relam = (SELECT oid FROM pg_am WHERE amname = 'ducklake')
		ORDER BY objid
		)",
	                   0);

	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_exec failed: error code %s", SPI_result_code_string(ret));

	if (SPI_processed == 0) {
		/* Reject variant columns added to non-ducklake tables */
		Oid variant_oid = pgducklake::VariantOid();
		if (OidIsValid(variant_oid)) {
			std::string check_sql = duckdb::StringUtil::Format(R"(
			SELECT 1
			FROM pg_catalog.pg_event_trigger_ddl_commands() cmds
			JOIN pg_catalog.pg_attribute a
			  ON cmds.objid = a.attrelid
			WHERE cmds.object_type IN ('table', 'table column')
			  AND a.attnum > 0 AND NOT a.attisdropped
			  AND a.atttypid = %u LIMIT 1)",
			                                                   variant_oid);
			ret = SPI_exec(check_sql.c_str(), 1);
			if (ret == SPI_OK_SELECT && SPI_processed > 0)
				ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				                errmsg(R"(ducklake.variant type can only be used with ducklake access method)")));
		}
		PG_RETURN_NULL();
	}

	HeapTuple tuple = SPI_tuptable->vals[0];
	bool isnull;
	Datum relid_datum = SPI_getbinval(tuple, SPI_tuptable->tupdesc, 1, &isnull);
	if (isnull)
		elog(ERROR, "Expected relid to be returned, but found NULL");

	Oid relid = DatumGetObjectId(relid_datum);

	Datum command_datum = SPI_getbinval(tuple, SPI_tuptable->tupdesc, 2, &isnull);
	CollectedCommand *collected = isnull ? NULL : (CollectedCommand *)DatumGetPointer(command_datum);

	std::string ddl_str;
	if (IsA(parsetree, RenameStmt)) {
		ddl_str = pgducklake::Ruleutils().get_rename_relationdef(relid, (RenameStmt *)parsetree);
	} else if (IsA(parsetree, AlterTableStmt)) {
		AlterTableStmt *filtered = FilterSkippedMissingOkAlters((AlterTableStmt *)parsetree, collected);
		if (filtered->cmds == NIL)
			PG_RETURN_NULL();
		ddl_str = pgducklake::Ruleutils().get_alter_tabledef(relid, filtered);
	} else {
		elog(ERROR, "Unexpected parsetree type in ALTER TABLE trigger: %d", nodeTag(parsetree));
	}

	elog(DEBUG1, "ALTER TABLE DDL for DuckLake: %s", ddl_str.c_str());

	/* Buffered rows have the old columns, so they reach DuckLake before it is altered. */
	bool alters_columns = !IsA(parsetree, RenameStmt) || ((RenameStmt *)parsetree)->renameType == OBJECT_COLUMN;
	if (alters_columns)
		pgducklake::FlushVolatileBufferLocked(relid);
	pgducklake::DuckDBQueryOrThrow(ddl_str);
	if (alters_columns)
		pgducklake::RebuildVolatileBuffer(relid);

	PG_RETURN_NULL();
}

DECLARE_PG_FUNCTION(ducklake_comment_trigger) {
	if (pgducklake::syncing_from_metadata)
		PG_RETURN_NULL();

	if (!CALLED_AS_EVENT_TRIGGER(fcinfo))
		elog(ERROR, "not fired by event trigger manager");

	EventTriggerData *trigger_data = (EventTriggerData *)fcinfo->context;
	Node *parsetree = trigger_data->parsetree;

	if (!IsA(parsetree, CommentStmt))
		PG_RETURN_NULL();

	CommentStmt *comment_stmt = (CommentStmt *)parsetree;

	if (comment_stmt->objtype != OBJECT_TABLE && comment_stmt->objtype != OBJECT_COLUMN)
		PG_RETURN_NULL();

	pgddb::SPIGuard<true> spi_guard;
	SetConfigOption("search_path", "pg_catalog, pg_temp", PGC_USERSET, PGC_S_SESSION);
	SetConfigOption("duckdb.force_execution", "false", PGC_USERSET, PGC_S_SESSION);

	int ret = SPI_exec(R"(
		SELECT
		  DISTINCT cmds.objid AS relid,
		  cmds.objsubid
		FROM pg_catalog.pg_event_trigger_ddl_commands() cmds
		JOIN pg_catalog.pg_class
		  ON cmds.objid = pg_class.oid
		WHERE cmds.object_type IN ('table', 'table column')
		  AND pg_class.relam = (SELECT oid FROM pg_am WHERE amname = 'ducklake')
		)",
	                   0);

	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_exec failed: error code %s", SPI_result_code_string(ret));

	if (SPI_processed == 0) {
		PG_RETURN_NULL();
	}

	HeapTuple tuple = SPI_tuptable->vals[0];
	bool isnull;
	Datum relid_datum = SPI_getbinval(tuple, SPI_tuptable->tupdesc, 1, &isnull);
	if (isnull)
		elog(ERROR, "Expected relid to be returned, but found NULL");

	Oid relid = DatumGetObjectId(relid_datum);

	Datum subid_datum = SPI_getbinval(tuple, SPI_tuptable->tupdesc, 2, &isnull);
	int32 objsubid = isnull ? 0 : DatumGetInt32(subid_datum);

	std::string comment_ddl;
	std::string rel_name(pgddb_relation_name(relid));

	if (objsubid > 0) {
		char *col_name = get_attname(relid, (AttrNumber)objsubid, false);
		comment_ddl =
		    "COMMENT ON COLUMN " + rel_name + "." + duckdb::KeywordHelper::WriteOptionallyQuoted(col_name) + " IS ";
	} else {
		comment_ddl = "COMMENT ON TABLE " + rel_name + " IS ";
	}

	if (comment_stmt->comment != nullptr) {
		comment_ddl += quote_literal_cstr(comment_stmt->comment);
	} else {
		comment_ddl += "NULL";
	}

	elog(DEBUG1, "COMMENT DDL for DuckLake: %s", comment_ddl.c_str());

	pgducklake::DuckDBQueryOrThrow(comment_ddl);

	PG_RETURN_NULL();
}

} // extern "C"

namespace pgducklake {

namespace {

std::vector<Query *> pending_ctas_queries;

} // namespace

void
PushPendingCtasQuery(Query *query) {
	pending_ctas_queries.push_back(query);
}

Query *
TakePendingCtasQuery() {
	if (pending_ctas_queries.empty())
		return nullptr;
	Query *query = pending_ctas_queries.back();
	pending_ctas_queries.pop_back();
	return query;
}

void
RemovePendingCtasQuery(Query *query) {
	if (!pending_ctas_queries.empty() && pending_ctas_queries.back() == query)
		pending_ctas_queries.pop_back();
}

namespace {

/* Map a DuckLake type string to a PG type string, falling back to "text". */
std::string
DuckLakeTypeToPgType(const char *dl_type) {
	try {
		auto logical_type = duckdb::DuckLakeTypes::FromString(dl_type);
		Oid pg_type = InvalidOid;
		int32_t typemod = -1;

		switch (logical_type.id()) {
		case duckdb::LogicalTypeId::BOOLEAN:
			pg_type = BOOLOID;
			break;
		case duckdb::LogicalTypeId::TINYINT:
		case duckdb::LogicalTypeId::SMALLINT:
		case duckdb::LogicalTypeId::UTINYINT:
			pg_type = INT2OID;
			break;
		case duckdb::LogicalTypeId::INTEGER:
		case duckdb::LogicalTypeId::USMALLINT:
			pg_type = INT4OID;
			break;
		case duckdb::LogicalTypeId::BIGINT:
		case duckdb::LogicalTypeId::UINTEGER:
			pg_type = INT8OID;
			break;
		case duckdb::LogicalTypeId::HUGEINT:
		case duckdb::LogicalTypeId::UBIGINT:
		case duckdb::LogicalTypeId::UHUGEINT:
			pg_type = NUMERICOID;
			break;
		case duckdb::LogicalTypeId::FLOAT:
			pg_type = FLOAT4OID;
			break;
		case duckdb::LogicalTypeId::DOUBLE:
			pg_type = FLOAT8OID;
			break;
		case duckdb::LogicalTypeId::DECIMAL: {
			pg_type = NUMERICOID;
			uint8_t width, scale;
			logical_type.GetDecimalProperties(width, scale);
			typemod = ((width << 16) | (scale & 0x7ff)) + VARHDRSZ;
			break;
		}
		case duckdb::LogicalTypeId::VARCHAR:
			pg_type = TEXTOID;
			break;
		case duckdb::LogicalTypeId::BLOB:
			pg_type = BYTEAOID;
			break;
		case duckdb::LogicalTypeId::UUID:
			pg_type = UUIDOID;
			break;
		case duckdb::LogicalTypeId::DATE:
			pg_type = DATEOID;
			break;
		case duckdb::LogicalTypeId::TIME:
			pg_type = TIMEOID;
			break;
		case duckdb::LogicalTypeId::TIME_TZ:
			pg_type = TIMETZOID;
			break;
		case duckdb::LogicalTypeId::TIMESTAMP:
		case duckdb::LogicalTypeId::TIMESTAMP_MS:
		case duckdb::LogicalTypeId::TIMESTAMP_NS:
		case duckdb::LogicalTypeId::TIMESTAMP_SEC:
			pg_type = TIMESTAMPOID;
			break;
		case duckdb::LogicalTypeId::TIMESTAMP_TZ:
			pg_type = TIMESTAMPTZOID;
			break;
		case duckdb::LogicalTypeId::INTERVAL:
			pg_type = INTERVALOID;
			break;
		case duckdb::LogicalTypeId::VARIANT:
			return "ducklake.variant";
		default:
			return "text";
		}

		return format_type_with_typemod(pg_type, typemod);
	} catch (...) {
		return "text";
	}
}

} // anonymous namespace

/* Emit CREATE TABLE ... USING ducklake for tables with begin_snapshot = sid, or all
 * current tables if sid is NULL, not already in pg_class. Caller must have an active SPI connection. */
void
SyncNewTables(const char *sid) {
	const char *metadata = MetadataSchemaIdentifier();
	std::string query = duckdb::StringUtil::Format(R"(
		SELECT s.schema_name, t.table_name,
		       c.column_name, COALESCE(e.column_type, c.column_type), c.nulls_allowed,
		       e.column_type IS NOT NULL
		FROM %s.ducklake_table t
		JOIN %s.ducklake_schema s ON t.schema_id = s.schema_id
		LEFT JOIN %s.ducklake_column c ON t.table_id = c.table_id
		  AND c.parent_column IS NULL
		  AND c.end_snapshot IS NULL
		LEFT JOIN %s.ducklake_column e ON c.column_type = 'list'
		  AND e.table_id = c.table_id
		  AND e.parent_column = c.column_id
		  AND e.column_type NOT IN ('list', 'struct', 'map')
		  AND e.end_snapshot IS NULL
		WHERE %s
		  AND s.end_snapshot IS NULL
		ORDER BY t.table_id, c.column_order
		)",
	                                               metadata, metadata, metadata, metadata,
	                                               sid ? "t.begin_snapshot = " + std::string(sid)
	                                                   : std::string("t.end_snapshot IS NULL"));

	int ret = SPI_exec(query.c_str(), 0);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_exec failed: %s", SPI_result_code_string(ret));

	/* Save results -- SPI_exec invalidates previous tuptable */
	struct ColInfo {
		std::string schema_name, table_name, col_name, col_type;
		bool not_null, has_col, is_array;
	};
	std::vector<ColInfo> cols;
	for (uint64_t i = 0; i < SPI_processed; ++i) {
		HeapTuple tup = SPI_tuptable->vals[i];
		TupleDesc td = SPI_tuptable->tupdesc;
		ColInfo ci;
		char *v;
		v = SPI_getvalue(tup, td, 1);
		ci.schema_name = v ? v : "";
		v = SPI_getvalue(tup, td, 2);
		ci.table_name = v ? v : "";
		v = SPI_getvalue(tup, td, 3);
		ci.has_col = (v != nullptr);
		ci.col_name = v ? v : "";
		v = SPI_getvalue(tup, td, 4);
		ci.col_type = v ? v : "";
		v = SPI_getvalue(tup, td, 5);
		ci.not_null = (v && strcmp(v, "f") == 0);
		v = SPI_getvalue(tup, td, 6);
		ci.is_array = (v && strcmp(v, "t") == 0);
		cols.push_back(std::move(ci));
	}

	/* Group by table and emit CREATE TABLE DDL */
	std::string prev_schema, prev_table, ddl;
	bool first_col = true;
	bool skip_table = false;

	auto emit_ddl = [&]() {
		if (!ddl.empty() && !skip_table) {
			ddl += ") USING ducklake";
			elog(DEBUG1, "Metadata sync: %s", ddl.c_str());
			ret = SPI_exec(ddl.c_str(), 0);
			if (ret != SPI_OK_UTILITY)
				elog(ERROR, "SPI_exec CREATE TABLE failed: %s", SPI_result_code_string(ret));
		}
		ddl.clear();
		skip_table = false;
	};

	for (auto &ci : cols) {
		if (ci.schema_name != prev_schema || ci.table_name != prev_table) {
			emit_ddl();

			/* Skip if table already exists in pg_class */
			Oid nsp_oid = get_namespace_oid(ci.schema_name.c_str(), true);
			if (OidIsValid(nsp_oid) && OidIsValid(get_relname_relid(ci.table_name.c_str(), nsp_oid))) {
				if (!sid)
					ereport(ERROR,
					        (errcode(ERRCODE_DUPLICATE_TABLE),
					         errmsg("relation \"%s.%s\" already exists, but the DuckLake catalog has a table with "
					                "this name",
					                ci.schema_name.c_str(), ci.table_name.c_str())));
				skip_table = true;
				prev_schema = ci.schema_name;
				prev_table = ci.table_name;
				continue;
			}

			if (ci.schema_name != "public") {
				std::string cs = "CREATE SCHEMA IF NOT EXISTS ";
				cs += quote_identifier(ci.schema_name.c_str());
				ret = SPI_exec(cs.c_str(), 0);
				if (ret != SPI_OK_UTILITY)
					elog(ERROR, "SPI_exec CREATE SCHEMA failed: %s", SPI_result_code_string(ret));
			}

			ddl = "CREATE TABLE ";
			ddl += quote_identifier(ci.schema_name.c_str());
			ddl += ".";
			ddl += quote_identifier(ci.table_name.c_str());
			ddl += " (";
			first_col = true;
			prev_schema = ci.schema_name;
			prev_table = ci.table_name;
		}

		if (skip_table || !ci.has_col)
			continue;

		if (!first_col)
			ddl += ", ";
		ddl += quote_identifier(ci.col_name.c_str());
		ddl += " ";
		ddl += DuckLakeTypeToPgType(ci.col_type.c_str());
		if (ci.is_array)
			ddl += "[]";
		if (ci.not_null)
			ddl += " NOT NULL";
		first_col = false;
	}
	emit_ddl();
}

/* Drop pg_class entries for tables whose end_snapshot = sid.
 * Caller must have an active SPI connection. */
void
SyncDroppedTables(const char *sid) {
	const char *metadata = MetadataSchemaIdentifier();
	std::string query = duckdb::StringUtil::Format(R"(
		SELECT s.schema_name, t.table_name
		FROM %s.ducklake_table t
		JOIN %s.ducklake_schema s ON t.schema_id = s.schema_id
		WHERE t.end_snapshot = %s
		)",
	                                               metadata, metadata, sid);

	int ret = SPI_exec(query.c_str(), 0);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_exec failed: %s", SPI_result_code_string(ret));

	struct DropInfo {
		std::string schema_name, table_name;
	};
	std::vector<DropInfo> drops;
	for (uint64_t i = 0; i < SPI_processed; ++i) {
		HeapTuple tup = SPI_tuptable->vals[i];
		TupleDesc td = SPI_tuptable->tupdesc;
		DropInfo di;
		char *v;
		v = SPI_getvalue(tup, td, 1);
		di.schema_name = v ? v : "";
		v = SPI_getvalue(tup, td, 2);
		di.table_name = v ? v : "";
		drops.push_back(std::move(di));
	}

	for (auto &di : drops) {
		Oid nsp_oid = get_namespace_oid(di.schema_name.c_str(), true);
		if (!OidIsValid(nsp_oid))
			continue;
		if (!OidIsValid(get_relname_relid(di.table_name.c_str(), nsp_oid)))
			continue;

		std::string drop_ddl = "DROP TABLE ";
		drop_ddl += quote_identifier(di.schema_name.c_str());
		drop_ddl += ".";
		drop_ddl += quote_identifier(di.table_name.c_str());
		elog(DEBUG1, "Metadata sync: %s", drop_ddl.c_str());
		ret = SPI_exec(drop_ddl.c_str(), 0);
		if (ret != SPI_OK_UTILITY)
			elog(ERROR, "SPI_exec DROP TABLE failed: %s", SPI_result_code_string(ret));
	}
}

static const char *
DucklakeTableAmHook(const TableAmRoutine *am) {
	return am == &ducklake_methods ? PGDUCKLAKE_TABLE_AM : nullptr;
}

void
InitTableAmHook() {
	pgddb::table_am_get_name_hook = DucklakeTableAmHook;
}

} // namespace pgducklake
