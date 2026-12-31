#pragma once

/*
 * Volatile buffer: a pg_ducklake-only write tier for a DuckLake table, enabled
 * with CREATE TABLE ... WITH (ducklake.volatile_buffer = true).
 *
 * Inserts land in a PostgreSQL heap table and deletes of rows already in
 * DuckLake are recorded as tombstones in a second heap table: one roaring
 * bitmap of deleted row positions per data file. An UPDATE or MERGE removes the
 * old row versions that way and inserts the new ones. Buffered rows have no
 * DuckLake row id or snapshot id and are visible only through pg_ducklake;
 * other DuckLake readers see them once a flush writes them to DuckLake as data
 * files and delete files. Tombstones name rows by data file, so such a table
 * keeps nothing inlined, whatever its data_inlining_row_limit.
 *
 * The buffer keeps two generations in two fixed sets of heap tables. Writes go
 * to the latest generation, held in slot (generation % 2). A flush starts the
 * next generation in the other, empty slot, so writers continue while the
 * previous generation is written out and its slot truncated.
 */

#include "pgducklake/pg/declarations.hpp"

namespace pgducklake {

struct VolatileBuffer {
	Oid data_relid[2];   /* ducklake.volatile_data_<relid>_<slot>: buffered rows */
	Oid delete_relid[2]; /* ducklake.volatile_delete_<relid>_<slot>: deleted row positions per data file */
};

/* False when the table has no volatile buffer. */
bool GetVolatileBuffer(Oid relid, VolatileBuffer *buffer);

/* Caller must have an active SPI connection. */
void CreateVolatileBuffer(Oid relid);

void TruncateVolatileBuffer(Oid relid);

/* Drop-table event trigger: caller must have an active SPI connection. */
void ForgetDroppedVolatileBuffers();

/* ALTER TABLE on a table with a volatile buffer: flush before DuckLake is
 * altered, then give the buffer tables the new columns. No-ops without a buffer. */
void FlushVolatileBufferLocked(Oid relid);
void RebuildVolatileBuffer(Oid relid);

/* ALTER TABLE ... SET (ducklake.volatile_buffer = ...): flush the table's
 * inlined data and create the buffer, or flush and drop it. False when the
 * statement sets no DuckLake option. */
bool AlterVolatileBufferOption(AlterTableStmt *stmt);

/* Retarget an INSERT at the buffer heap table; returns the DuckLake table's OID,
 * or InvalidOid when the target has no volatile buffer. */
Oid RewriteVolatileInsert(Query *parse);

/* Plan a DELETE, UPDATE or MERGE on a table with a volatile buffer; NULL for
 * any other query. postgres_can_evaluate is false when the query calls
 * functions only DuckDB implements. */
PlannedStmt *PlanVolatileDml(Query *parse, const char *query_string, int cursor_options, ParamListInfo bound_params,
                             bool postgres_can_evaluate);

/* Retarget COPY ... FROM at the buffer heap table; false when not applicable. */
bool RewriteVolatileCopyFrom(CopyStmt *stmt);

/* The two steps of a flush. Each must run in its own transaction: rotating
 * blocks the table briefly, draining blocks it only while it commits. */

/* Start a new generation, freezing the current one. False when there is
 * nothing to flush or the previous generation has not been drained yet. */
bool RotateVolatileBuffer(Oid relid);

/* Write the frozen generation to DuckLake and truncate its slot. */
void DrainVolatileBuffer(Oid relid);

void InitVolatileBuffer();

// FROM-item text that reads a table with a volatile buffer (palloc'd), or nullptr for any other relation.
char *VolatileQueryRelation(Oid relid);

} // namespace pgducklake
