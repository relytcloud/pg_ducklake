#pragma once

/*
 * Worker side of the volatile buffer's tombstones. The tombstone tables
 * ducklake.volatile_delete_<relid>_<slot> hold one bitmap of deleted row
 * positions per data file; the backend of the session reads them.
 */

#include <duckdb/main/client_context.hpp>
#include <duckdb/main/extension/extension_loader.hpp>
#include <storage/ducklake_metadata_info.hpp>
#include <storage/ducklake_table_entry.hpp>

namespace pgducklake {

/* Whether the table has a volatile buffer, and so may have rows deleted that DuckLake does not know of. */
bool HasVolatileBuffer(duckdb::ClientContext &session, duckdb::DuckLakeTableEntry &table);

/* Attach the tombstones of both slots to the files of a scan; a no-op for a table without a volatile buffer. */
void AddVolatileDeletes(duckdb::ClientContext &session, duckdb::DuckLakeTableEntry &table,
                        duckdb::vector<duckdb::DuckLakeFileListEntry> &files);

/* Lock the data files a compaction of a table with a volatile buffer is about to rewrite against writers, for the
 * rest of the transaction. Returns the files to leave alone: those with tombstones, and those changed since the
 * snapshot. Returns nothing for a table without a volatile buffer. */
duckdb::set<duckdb::idx_t> LockVolatileCompactionSources(duckdb::ClientContext &session,
                                                         duckdb::DuckLakeTableEntry &table, duckdb::idx_t snapshot_id,
                                                         const duckdb::vector<duckdb::idx_t> &data_file_ids);

/* pgducklake_flush_position_deletes(schema, table, relid, slots): starts a flush in the current transaction.
 * Writes the tombstones of the given slots (bit 0, bit 1) into the delete files of the table, and makes
 * whatever the transaction writes afterwards go to files instead of being inlined. */
void RegisterVolatileDeleteFunctions(duckdb::ExtensionLoader &loader);

} // namespace pgducklake
