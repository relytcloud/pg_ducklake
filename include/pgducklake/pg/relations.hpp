#pragma once

#include "pgducklake/pg/declarations.hpp"

namespace pgducklake {

TupleDesc RelationGetDescr(Relation relation);

// Not thread-safe. Must be called under a lock.
Relation OpenRelation(Oid relationId);

// Not thread-safe. Must be called under a lock.
void CloseRelation(Relation relation);

int GetTupleDescNatts(const TupleDesc tupleDesc);

const char *GetAttName(const Form_pg_attribute);

bool AttIsDropped(const Form_pg_attribute att);

Form_pg_attribute GetAttr(const TupleDesc tupleDesc, int i);

double EstimateRelSize(Relation rel);

Oid GetRelidFromSchemaAndTable(const char *, const char *);

bool IsValidOid(Oid);

namespace pg {
Form_pg_attribute GetAttributeByName(TupleDesc tupdesc, const char *colname);
}

} // namespace pgducklake
