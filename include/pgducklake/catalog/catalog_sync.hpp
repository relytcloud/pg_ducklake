#pragma once

/* Sync framework: DuckDB metadata -> PG catalog. */

namespace pgducklake {

/* Prevents circular triggers during metadata->PG sync; also tells the utility hook to
 * skip DuckDB execution when creating ducklake_sorted indexes during sync. */
extern bool syncing_from_metadata;

/* While set, the snapshot trigger skips the sync. Save, set and restore around inserts into
 * ducklake_snapshot that have no DDL changes to reverse-sync. */
extern bool skip_snapshot_sync;

} // namespace pgducklake
