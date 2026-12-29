#include "pgducklake/metadata_schema.hpp"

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
#include "commands/extension.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
}

#include "pgddb/utility/cpp_wrapper.hpp"

namespace pgducklake {

namespace {

constexpr const char *kAnchorTable = "ducklake_metadata";

/* The metadata tables are extension members, so membership tells our catalog from other DuckLake
 * catalogs in the same database. */
Oid
FindAnchorTable() {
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
		Oid relid = ((Form_pg_class)GETSTRUCT(tup))->oid;
		if (getExtensionOfObject(RelationRelationId, relid) == extension_oid)
			found = relid;
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	return found;
}

} // namespace

const char *
MetadataSchemaName() {
	static Oid anchor_relid = InvalidOid;

	/* DROP EXTENSION, possibly in another session, invalidates the cached table. */
	char *relname = OidIsValid(anchor_relid) ? get_rel_name(anchor_relid) : NULL;
	if (!relname || strcmp(relname, kAnchorTable) != 0)
		anchor_relid = FindAnchorTable();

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

void
CreateMetadataSchema() {
	const char *name = MetadataSchemaName();
	if (strcmp(name, PGDUCKLAKE_PG_SCHEMA) == 0)
		return;
	if (name[0] == '\0' || strlen(name) >= NAMEDATALEN)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
		                errmsg("invalid value for parameter \"ducklake.metadata_schema\": \"%s\"", name),
		                errdetail("The name must have between 1 and %d bytes.", NAMEDATALEN - 1)));
	if (OidIsValid(get_namespace_oid(name, /*missing_ok=*/true)))
		ereport(ERROR, (errcode(ERRCODE_DUPLICATE_SCHEMA), errmsg("schema \"%s\" already exists", name),
		                errhint("pg_ducklake creates the schema named by ducklake.metadata_schema itself. "
		                        "Choose a name that is not in use.")));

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
