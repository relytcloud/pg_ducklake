duckdb_extension_load(json)
duckdb_extension_load(icu)
duckdb_extension_load(postgres_scanner
    GIT_URL https://github.com/duckdb/duckdb-postgres
    GIT_TAG 8b9d0bbe8de4c57fb90d9e2530f9ce39f8c4baf3
    SUBMODULES database-connector
)
duckdb_extension_load(ducklake
    SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}/third_party/ducklake
)
duckdb_extension_statically_link(json icu)
