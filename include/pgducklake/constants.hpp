#pragma once

#define PGDUCKLAKE_PG_EXTENSION "pg_ducklake"

// Catalog in DuckDB. Where DuckLake metadata + tables live.
#define PGDUCKLAKE_DUCKDB_CATALOG        "pgducklake"
#define PGDUCKLAKE_DUCKDB_CATALOG_QUOTED "'pgducklake'"

// Schema of the extension's functions and types, and the default schema of the metadata tables;
// see metadata_schema.hpp for the latter.
#define PGDUCKLAKE_PG_SCHEMA "ducklake"

// Must match `CREATE ACCESS METHOD ducklake` in the SQL.
#define PGDUCKLAKE_TABLE_AM "ducklake"

#define PGDUCKLAKE_SORTED_AM "ducklake_sorted"

/* Hard cap on concurrent maintenance workers (GUC max bound) */
#define DUCKLAKE_MAX_MAINTENANCE_WORKERS 8
