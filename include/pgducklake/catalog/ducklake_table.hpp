#pragma once

#include "pgducklake/pg/declarations.hpp"

namespace pgducklake {

/* ERROR unless `relid` is a DuckLake table. */
void EnsureDuckLakeTable(Oid relid);

/* True for a table that uses the ducklake table access method. */
bool IsDucklakeRelation(Relation rel);
bool IsDucklakeRelation(Oid relid);

/* ERROR if the table has triggers, rules or row-level security, which no DuckLake write runs. */
void RejectUnsupportedInsertTarget(Relation rel);

/* Preserve a CTAS query before PostgreSQL's planner destructively rewrites it.
 * The utility hook pushes it and the create-table event trigger consumes it. */
void PushPendingCtasQuery(Query *query);
Query *TakePendingCtasQuery();
void RemovePendingCtasQuery(Query *query);

/* Caller must have an active SPI connection. */
void SyncNewTables(const char *snapshot_id);
void SyncDroppedTables(const char *snapshot_id);

} // namespace pgducklake
