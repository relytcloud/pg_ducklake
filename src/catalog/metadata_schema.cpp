#include "pgducklake/catalog/metadata_schema.hpp"

#include "pgducklake/constants.hpp"
#include "pgducklake/guc.hpp"

#include <duckdb/common/error_data.hpp>

extern "C" {
#include "postgres.h"

#include "access/genam.h"
#include "access/htup_details.h"
#include "access/table.h"
#include "catalog/dependency.h"
#include "catalog/indexing.h"
#include "catalog/namespace.h"
#include "catalog/pg_class.h"
#include "catalog/pg_namespace.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_trigger.h"
#include "commands/extension.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/syscache.h"
}

#include "pgducklake/pg/cpp_wrapper.hpp"

namespace pgducklake {

namespace {

constexpr const char *kAnchorTable = "ducklake_metadata";

Oid
SyncTriggerFunctionOid() {
	Oid nsp = get_namespace_oid(PGDUCKLAKE_PG_SCHEMA, /*missing_ok=*/true);
	return GetSysCacheOid3(PROCNAMEARGSNSP, Anum_pg_proc_oid, CStringGetDatum("_snapshot_trigger"),
	                       PointerGetDatum(buildoidvector(NULL, 0)), ObjectIdGetDatum(nsp));
}

bool
HasSyncTrigger(Oid namespace_oid, Oid trigger_function) {
	Oid snapshot_table = get_relname_relid("ducklake_snapshot", namespace_oid);
	if (!OidIsValid(snapshot_table) || !OidIsValid(trigger_function))
		return false;

	Relation rel = table_open(TriggerRelationId, AccessShareLock);
	ScanKeyData key;
	ScanKeyInit(&key, Anum_pg_trigger_tgrelid, BTEqualStrategyNumber, F_OIDEQ, ObjectIdGetDatum(snapshot_table));
	SysScanDesc scan = systable_beginscan(rel, TriggerRelidNameIndexId, true, NULL, 1, &key);
	bool found = false;
	HeapTuple tup;
	while (!found && HeapTupleIsValid(tup = systable_getnext(scan)))
		found = ((Form_pg_trigger)GETSTRUCT(tup))->tgfoid == trigger_function;
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	return found;
}

/* Our catalog's tables are extension members, or carry our sync trigger if the catalog existed before. */
Oid
FindAnchorTable(Oid trigger_function) {
	Oid extension_oid = get_extension_oid(PGDUCKLAKE_PG_EXTENSION, /*missing_ok=*/true);
	if (!OidIsValid(extension_oid))
		return InvalidOid;

	Relation rel = table_open(RelationRelationId, AccessShareLock);
	ScanKeyData key;
	ScanKeyInit(&key, Anum_pg_class_relname, BTEqualStrategyNumber, F_NAMEEQ, CStringGetDatum(kAnchorTable));
	SysScanDesc scan = systable_beginscan(rel, ClassNameNspIndexId, true, NULL, 1, &key);
	Oid found = InvalidOid;
	HeapTuple tup;
	while (!OidIsValid(found) && HeapTupleIsValid(tup = systable_getnext(scan))) {
		Form_pg_class form = (Form_pg_class)GETSTRUCT(tup);
		if (getExtensionOfObject(RelationRelationId, form->oid) == extension_oid ||
		    HasSyncTrigger(form->relnamespace, trigger_function))
			found = form->oid;
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	return found;
}

} // namespace

const char *
MetadataSchemaName() {
	static Oid anchor_relid = InvalidOid;
	static Oid anchor_trigger_function = InvalidOid;

	/* DROP EXTENSION, possibly in another session, invalidates the cached table. */
	Oid trigger_function = SyncTriggerFunctionOid();
	char *relname = OidIsValid(anchor_relid) ? get_rel_name(anchor_relid) : NULL;
	if (!relname || strcmp(relname, kAnchorTable) != 0 || trigger_function != anchor_trigger_function) {
		anchor_relid = FindAnchorTable(trigger_function);
		anchor_trigger_function = trigger_function;
	}

	if (OidIsValid(anchor_relid))
		return get_namespace_name(get_rel_namespace(anchor_relid));
	return creating_extension ? metadata_schema : PGDUCKLAKE_PG_SCHEMA;
}

const char *
MetadataSchemaIdentifier() {
	return quote_identifier(MetadataSchemaName());
}

Oid
MetadataSchemaOid() {
	return get_namespace_oid(MetadataSchemaName(), /*missing_ok=*/false);
}

bool
MetadataSchemaIsAdopted() {
	return !OidIsValid(getExtensionOfObject(NamespaceRelationId, MetadataSchemaOid()));
}

void
CreateMetadataSchema() {
	const char *name = MetadataSchemaName();
	if (strcmp(name, PGDUCKLAKE_PG_SCHEMA) == 0)
		return;
	if (name[0] == '\0' || strlen(name) >= NAMEDATALEN)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
		                errmsg("invalid value for parameter \"ducklake.metadata_schema\": \"%s\"", name),
		                errdetail("The name must have between 1 and %d bytes.", NAMEDATALEN - 1)));
	Oid existing = get_namespace_oid(name, /*missing_ok=*/true);
	if (OidIsValid(existing)) {
		if (OidIsValid(get_relname_relid(kAnchorTable, existing)))
			return;
		ereport(ERROR, (errcode(ERRCODE_DUPLICATE_SCHEMA),
		                errmsg("schema \"%s\" already exists and holds no DuckLake catalog", name),
		                errhint("Set ducklake.metadata_schema to a new name, or to the schema of an existing DuckLake "
		                        "catalog.")));
	}

	SPI_connect();
	int ret = SPI_execute(psprintf("CREATE SCHEMA %s", quote_identifier(name)), false, 0);
	if (ret != SPI_OK_UTILITY)
		elog(ERROR, "could not create schema \"%s\": %s", name, SPI_result_code_string(ret));
	SPI_finish();
}

} // namespace pgducklake

extern "C" {

DECLARE_PG_FUNCTION(ducklake_metadata_schema) {
	PG_RETURN_TEXT_P(cstring_to_text(pgducklake::MetadataSchemaName()));
}

} // extern "C"
