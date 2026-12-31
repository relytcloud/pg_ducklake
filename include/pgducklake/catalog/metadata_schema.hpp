#pragma once

#include "pgducklake/pg/declarations.hpp"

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

/* Whether CREATE EXTENSION found the catalog instead of creating it. */
bool MetadataSchemaIsAdopted();

/* During CREATE EXTENSION: creates the schema, unless it already holds a DuckLake catalog. */
void CreateMetadataSchema();

} // namespace pgducklake
