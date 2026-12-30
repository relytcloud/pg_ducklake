/*
 * catalog_sync.cpp -- Reverse sync framework: DuckDB metadata -> PG catalog.
 */

#include "pgducklake/catalog/catalog_sync.hpp"
#include "pgducklake/catalog/ducklake_table.hpp"
#include "pgducklake/catalog/sorted_by.hpp"
#include "pgducklake/guc.hpp"

#include <string>

#include "pgducklake/pg/cpp_wrapper.hpp"

extern "C" {
#include "postgres.h"

#include "commands/trigger.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "utils/elog.h"
#include "utils/guc.h"
#include "utils/rel.h"
#include "utils/timestamp.h"
}

namespace pgducklake {

bool in_metadata_sync = false;
bool in_local_commit = false;

} // namespace pgducklake

extern "C" {

/* AFTER INSERT on ducklake.ducklake_snapshot: reverse-syncs DDL made by external
 * DuckDB clients into the PG catalog. */
DECLARE_PG_FUNCTION(ducklake_snapshot_trigger) {
	if (!CALLED_AS_TRIGGER(fcinfo))
		elog(ERROR, "not fired by trigger manager");

	TriggerData *trigdata = (TriggerData *)fcinfo->context;

	/* A local commit has no DDL to reverse-sync; enable_metadata_sync
	 * off opts out of the per-commit sync overhead. */
	if (pgducklake::in_local_commit || !pgducklake::enable_metadata_sync) {
		return PointerGetDatum(trigdata->tg_trigtuple);
	}

	bool isnull;
	int64 snapshot_id = DatumGetInt64(SPI_getbinval(trigdata->tg_trigtuple, trigdata->tg_relation->rd_att, 1, &isnull));
	if (isnull)
		elog(ERROR, "snapshot_id is NULL");

	SPI_connect();

	auto save_nestlevel = NewGUCNestLevel();
	SetConfigOption("duckdb.force_execution", "false", PGC_USERSET, PGC_S_SESSION);

	bool save_in_metadata_sync = pgducklake::in_metadata_sync;
	pgducklake::in_metadata_sync = true;

	PG_TRY();
	{
		std::string sid = std::to_string(snapshot_id);
		pgducklake::SyncNewTables(sid.c_str());
		pgducklake::SyncDroppedTables(sid.c_str());
		pgducklake::SyncSortKeys(sid.c_str());
	}
	PG_FINALLY();
	{
		pgducklake::in_metadata_sync = save_in_metadata_sync;
	}
	PG_END_TRY();

	AtEOXact_GUC(false, save_nestlevel);
	SPI_finish();
	return PointerGetDatum(trigdata->tg_trigtuple);
}
}
