#pragma once

/*
 * Volatile buffer: a pg_ducklake-only write tier for a DuckLake table, enabled
 * with CREATE TABLE ... WITH (ducklake.volatile_buffer = true).
 *
 * Inserts land in a PostgreSQL heap table and deletes of rows already in data
 * files are recorded as tombstones in a second heap table. Buffered rows have no
 * DuckLake row id or snapshot id and are visible only through pg_ducklake; other
 * DuckLake readers see them once ducklake.flush_volatile_buffer() moves them
 * into data files and delete files. It is unrelated to DuckLake data inlining.
 */

#include "pgddb/pg/declarations.hpp"

namespace pgducklake {

struct VolatileBuffer {
	Oid data_relid;   /* ducklake.volatile_data_<relid>: buffered rows */
	Oid delete_relid; /* ducklake.volatile_delete_<relid>: row ids deleted from data files */
};

/* False when the table has no volatile buffer. */
bool GetVolatileBuffer(Oid relid, VolatileBuffer *buffer);

/* Caller must have an active SPI connection. */
void CreateVolatileBuffer(Oid relid);

void TruncateVolatileBuffer(Oid relid);

/* Drop-table event trigger: caller must have an active SPI connection. */
void ForgetDroppedVolatileBuffers();

void RejectVolatileBufferAlter(Oid relid);

/* Retarget an INSERT at the buffer heap table; returns the DuckLake table's OID,
 * or InvalidOid when the target has no volatile buffer. */
Oid RewriteVolatileInsert(Query *parse);

/* Plan a DELETE on a table with a volatile buffer; NULL for any other query.
 * UPDATE and MERGE on such a table are rejected. postgres_can_evaluate is false
 * when the query calls functions only DuckDB implements. */
PlannedStmt *PlanVolatileDml(Query *parse, const char *query_string, int cursor_options, ParamListInfo bound_params,
                             bool postgres_can_evaluate);

/* Retarget COPY ... FROM at the buffer heap table; false when not applicable. */
bool RewriteVolatileCopyFrom(CopyStmt *stmt);

void InitVolatileBuffer();

} // namespace pgducklake
