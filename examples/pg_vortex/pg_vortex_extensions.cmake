duckdb_extension_load(json)
duckdb_extension_load(icu)
duckdb_extension_load(httpfs
    GIT_URL https://github.com/duckdb/duckdb-httpfs
    GIT_TAG f71cfdb4bff85b9e15b1f3b842d9aa395aff0167
)
duckdb_extension_load(vortex
    GIT_URL https://github.com/vortex-data/duckdb-vortex
    GIT_TAG 89091fc7dfa8b5e924b2596be65e2a91d6778ef5
    APPLY_PATCHES
)
duckdb_extension_statically_link(json icu httpfs vortex)
