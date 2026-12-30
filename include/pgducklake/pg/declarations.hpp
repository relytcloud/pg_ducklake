#pragma once

#include <inttypes.h>

#include "pg_config.h" // macro-only PG header, for PG_VERSION_NUM

// Postgres C declarations for mostly-C++ files; must contain no C++, only PG C decls.

extern "C" {
typedef int16_t AttrNumber;

typedef double Cardinality;

#if PG_VERSION_NUM >= 190000
typedef uint64_t Datum;
#else
typedef uintptr_t Datum;
#endif

struct MemoryContextData;
typedef MemoryContextData *MemoryContext;

struct FormData_pg_attribute;
typedef FormData_pg_attribute *Form_pg_attribute;

struct List;

struct Node;

typedef unsigned int Oid;

struct ParamListInfoData;
typedef struct ParamListInfoData *ParamListInfo;

struct AlterTableStmt;
struct CallStmt;
struct CopyStmt;
struct DropStmt;
struct IndexStmt;
struct PlannedStmt;

struct Query;

struct RelationData;
typedef struct RelationData *Relation;

struct SnapshotData;
typedef struct SnapshotData *Snapshot;

struct TupleTableSlot;

typedef uint32_t SubTransactionId;

struct Plan;

struct FuncExpr;

typedef struct FunctionCallInfoBaseData *FunctionCallInfo;

struct ExplainState;

struct CustomScanMethods;

struct dsm_segment;
typedef uint32_t dsm_handle;
struct shm_mq;
struct shm_mq_handle;
}
