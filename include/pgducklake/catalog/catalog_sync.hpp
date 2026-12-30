#pragma once

/* Sync framework: DuckDB metadata -> PG catalog. */

namespace pgducklake {

/* True while this backend applies DuckLake metadata changes to the PostgreSQL catalog. */
extern bool in_metadata_sync;

/* True while this backend itself inserts the ducklake_snapshot row. */
extern bool in_local_commit;

} // namespace pgducklake
