/*
 * catalog_sync.cpp -- Reverse sync framework: DuckDB metadata -> PG catalog.
 */

#include "pgducklake/catalog/catalog_sync.hpp"
#include "pgducklake/catalog/ducklake_table.hpp"
#include "pgducklake/catalog/metadata_schema.hpp"
#include "pgducklake/catalog/sorted_by.hpp"
#include "pgducklake/guc.hpp"

#include "pgducklake/pg/cpp_wrapper.hpp"

extern "C" {
#include "postgres.h"

#include "commands/extension.h"
#include "commands/trigger.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "storage/proc.h"
#include "utils/elog.h"
#include "utils/guc.h"
#include "utils/rel.h"
}

namespace pgducklake {

bool in_metadata_sync = false;
bool in_local_commit = false;

} // namespace pgducklake

extern "C" {

/* WHEN condition of the snapshot trigger: a row this backend inserts for a commit of its own queues no event. */
DECLARE_PG_FUNCTION(ducklake_in_local_commit) {
	PG_RETURN_BOOL(pgducklake::in_local_commit);
}

/* Row trigger on the ducklake_snapshot table, deferred to commit so that the rows of the snapshot exist:
 * mirrors DDL made by external DuckDB clients into the PG catalog. */
DECLARE_PG_FUNCTION(ducklake_snapshot_trigger) {
	if (!CALLED_AS_TRIGGER(fcinfo))
		elog(ERROR, "not fired by trigger manager");

	TriggerData *trigdata = (TriggerData *)fcinfo->context;

	/* A catalog from before 1.2.0 fires this without the WHEN condition, at the insert. */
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
	/* Every other DuckLake commit waits for the snapshot row of this transaction: give up on a lock when
	 * PostgreSQL would look for a deadlock. */
	if (LockTimeout == 0 || LockTimeout > DeadlockTimeout)
		SetConfigOption("lock_timeout", psprintf("%d", DeadlockTimeout), PGC_USERSET, PGC_S_SESSION);

	bool save_in_metadata_sync = pgducklake::in_metadata_sync;
	pgducklake::in_metadata_sync = true;

	PG_TRY();
	{
		char *sid = psprintf(INT64_FORMAT, snapshot_id);
		/* Drops first: one snapshot can drop a table and create another of its name. */
		pgducklake::SyncDroppedTables(sid);
		pgducklake::SyncNewTables(sid);
		pgducklake::SyncSortKeys(sid);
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

/* Creates the PG tables of a catalog that existed before CREATE EXTENSION. */
DECLARE_PG_FUNCTION(ducklake_sync_adopted_catalog) {
	if (!creating_extension)
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
		                errmsg("ducklake._sync_adopted_catalog() can only be called during CREATE EXTENSION")));
	if (!pgducklake::MetadataSchemaIsAdopted())
		PG_RETURN_BOOL(false);

	SPI_connect();
	auto save_nestlevel = NewGUCNestLevel();
	SetConfigOption("duckdb.force_execution", "false", PGC_USERSET, PGC_S_SESSION);

	/* Not extension members: users must be able to drop these tables. */
	creating_extension = false;
	pgducklake::in_metadata_sync = true;
	PG_TRY();
	{
		pgducklake::SyncNewTables(nullptr);
		pgducklake::SyncSortKeys(nullptr);
	}
	PG_FINALLY();
	{
		pgducklake::in_metadata_sync = false;
		creating_extension = true;
	}
	PG_END_TRY();

	AtEOXact_GUC(false, save_nestlevel);
	SPI_finish();
	PG_RETURN_BOOL(true);
}
}
