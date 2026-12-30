#pragma once

#include <string>

#include "pgducklake/pg/declarations.hpp" // Oid, Relation

// Postgres parse nodes, used by pointer only.
struct AlterTableStmt;
struct RenameStmt;

namespace pgducklake {

// DuckDB DDL deparsers: turn a Postgres relation or an ALTER / RENAME / CALL /
// CREATE INDEX parsetree into the equivalent DuckDB statement.

// CREATE TABLE emits schema, defaults, NOT NULL / CHECK; no UNIQUE/PK.
std::string GetTableDef(Oid relation_oid);
std::string GetAlterTableDef(Oid relation_oid, AlterTableStmt *alter_stmt);
std::string GetRenameRelationDef(Oid relation_oid, RenameStmt *rename_stmt);

// Deparse a CALL of a ducklake-only procedure into the DuckDB statement.
std::string GetCallDef(CallStmt *call);

// Deparse CREATE INDEX ... USING ducklake_sorted to "ALTER TABLE <rel> SET SORTED BY (...)".
std::string GetCreateSortedIndexDef(IndexStmt *stmt);

} // namespace pgducklake
