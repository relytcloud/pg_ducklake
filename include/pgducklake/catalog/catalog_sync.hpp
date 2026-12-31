#pragma once

/*
 * Sync framework: DuckDB metadata -> PG catalog.
 *
 * DuckDB clients that attach the DuckLake catalog directly commit DDL without PostgreSQL seeing a statement.
 * ducklake_snapshot_trigger, a constraint trigger on the ducklake_snapshot table deferred to commit, mirrors the
 * tables and sort keys of each snapshot such a client inserted into the PostgreSQL catalog, as the committing
 * role. An error fails that commit.
 */

namespace pgducklake {

/* True while this backend applies DuckLake metadata changes to the PostgreSQL catalog. */
extern bool in_metadata_sync;

/* True while this backend inserts the ducklake_snapshot row of a commit made through pg_ducklake. The WHEN
 * condition of the snapshot trigger reads it at the insert, so such a commit is not mirrored. */
extern bool in_local_commit;

} // namespace pgducklake
