#pragma once

#define PGDUCKLAKE_PG_EXTENSION "pg_ducklake"

// Catalog in DuckDB. Where DuckLake metadata + tables live.
#define PGDUCKLAKE_DUCKDB_CATALOG        "pgducklake"
#define PGDUCKLAKE_DUCKDB_CATALOG_QUOTED "'pgducklake'"

// Companion catalog backed by libpgddb's PostgresStorageExtension. Lets
// DuckDB queries reach PG heap tables / foreign tables / views.
#define PGDUCKLAKE_PG_STORAGE_CATALOG "pgduckdb"

// Schema of the extension's functions and types, and the default schema of the metadata tables;
// see metadata_schema.hpp for the latter.
#define PGDUCKLAKE_PG_SCHEMA "ducklake"

// Must match `CREATE ACCESS METHOD ducklake` in the SQL and the table_am_get_name_hook prefix.
#define PGDUCKLAKE_TABLE_AM "ducklake"

#define PGDUCKLAKE_SORTED_AM "ducklake_sorted"
