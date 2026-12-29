#pragma once

#include "pgddb/pg/declarations.hpp"

namespace pgducklake {

/*
 * PostgreSQL schema that holds the ducklake_* metadata tables. Chosen by ducklake.metadata_schema at
 * CREATE EXTENSION; the extension's own objects always live in PGDUCKLAKE_PG_SCHEMA.
 * These read PostgreSQL catalogs: backend thread only.
 */
const char *MetadataSchemaName();
/* MetadataSchemaName() quoted as needed for use in PostgreSQL SQL. */
const char *MetadataSchemaIdentifier();
Oid MetadataSchemaOid();

/* Creates the schema during CREATE EXTENSION when it is not the extension's own. */
void CreateMetadataSchema();

} // namespace pgducklake
