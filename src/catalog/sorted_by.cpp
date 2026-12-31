/*
 * sorted_by.cpp -- ducklake_sorted index AM, procedures, and sync.
 *
 * The index AM stores no data and is never used by the planner; it exists only
 * as a pg_class marker the utility hook translates into ALTER TABLE ... SET
 * SORTED BY in DuckDB.
 */

#include "pgducklake/catalog/sorted_by.hpp"
#include "pgducklake/catalog/catalog_sync.hpp"
#include "pgducklake/catalog/ducklake_table.hpp"
#include "pgducklake/catalog/metadata_schema.hpp"
#include "pgducklake/constants.hpp"
#include "pgducklake/planner/ddl_ruleutils.hpp"
#include "pgducklake/worker/duckdb_manager.hpp"
#include "pgducklake/worker/duckdb_worker.hpp"

#include <string>

#include <duckdb/common/sql_identifier.hpp>

#include "pgducklake/pg/cpp_wrapper.hpp"

extern "C" {
#include "postgres.h"

#include "access/amapi.h"
#include "access/relation.h"
#include "access/reloptions.h"
#include "catalog/index.h"
#include "catalog/namespace.h"
#include "catalog/pg_class.h"
#include "commands/defrem.h"
#include "executor/spi.h"
#include "nodes/parsenodes.h"
#include "nodes/pathnodes.h"
#include "nodes/value.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/selfuncs.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"

#include "pgducklake/planner/ruleutils.h"

PG_FUNCTION_INFO_V1(ducklake_sorted_am_handler);

static IndexBuildResult *
sorted_ambuild(Relation heap, Relation index, IndexInfo *indexInfo) {
	IndexBuildResult *result = (IndexBuildResult *)palloc0(sizeof(IndexBuildResult));
	result->heap_tuples = 0;
	result->index_tuples = 0;
	return result;
}

static void
sorted_ambuildempty(Relation index) {
}

static bool
sorted_aminsert(Relation rel, Datum *values, bool *isnull, ItemPointer ht_ctid, Relation heapRel,
                IndexUniqueCheck checkUnique, bool indexUnchanged, IndexInfo *indexInfo) {
	return false;
}

static IndexBulkDeleteResult *
sorted_ambulkdelete(IndexVacuumInfo *info, IndexBulkDeleteResult *stats, IndexBulkDeleteCallback callback,
                    void *callback_state) {
	return stats;
}

static IndexBulkDeleteResult *
sorted_amvacuumcleanup(IndexVacuumInfo *info, IndexBulkDeleteResult *stats) {
	return stats;
}

static void
sorted_amcostestimate(PlannerInfo *root, IndexPath *path, double loop_count, Cost *indexStartupCost,
                      Cost *indexTotalCost, Selectivity *indexSelectivity, double *indexCorrelation,
                      double *indexPages) {
	*indexStartupCost = 1.0e10;
	*indexTotalCost = 1.0e10;
	*indexSelectivity = 1.0;
	*indexCorrelation = 0.0;
	*indexPages = 0;
}

static bytea *
sorted_amoptions(Datum reloptions, bool validate) {
	return NULL;
}

static bool
sorted_amvalidate(Oid opclassoid) {
	return true;
}

static IndexScanDesc
sorted_ambeginscan(Relation rel, int nkeys, int norderbys) {
	return RelationGetIndexScan(rel, nkeys, norderbys);
}

static void
sorted_amrescan(IndexScanDesc scan, ScanKey keys, int nkeys, ScanKey orderbys, int norderbys) {
}

static void
sorted_amendscan(IndexScanDesc scan) {
}

Datum
ducklake_sorted_am_handler(PG_FUNCTION_ARGS) {
	IndexAmRoutine *amroutine = makeNode(IndexAmRoutine);

	amroutine->amstrategies = 0;
	amroutine->amsupport = 0;
	amroutine->amoptsprocnum = 0;
	amroutine->amcanorder = true;
	amroutine->amcanorderbyop = false;
	amroutine->amcanbackward = false;
	amroutine->amcanunique = false;
	amroutine->amcanmulticol = true;
	amroutine->amoptionalkey = false;
	amroutine->amsearcharray = false;
	amroutine->amsearchnulls = false;
	amroutine->amstorage = false;
	amroutine->amclusterable = false;
	amroutine->ampredlocks = false;
	amroutine->amcanparallel = false;
#if PG_VERSION_NUM >= 170000
	amroutine->amcanbuildparallel = false;
#endif
	amroutine->amcaninclude = false;
	amroutine->amusemaintenanceworkmem = false;
#if PG_VERSION_NUM >= 180000
	amroutine->amsummarizing = false;
#else
	amroutine->amparallelvacuumoptions = 0;
#endif
	amroutine->amkeytype = InvalidOid;

	amroutine->ambuild = sorted_ambuild;
	amroutine->ambuildempty = sorted_ambuildempty;
	amroutine->aminsert = sorted_aminsert;
	amroutine->ambulkdelete = sorted_ambulkdelete;
	amroutine->amvacuumcleanup = sorted_amvacuumcleanup;
	amroutine->amcanreturn = NULL;
	amroutine->amcostestimate = sorted_amcostestimate;
	amroutine->amoptions = sorted_amoptions;
	amroutine->amproperty = NULL;
	amroutine->ambuildphasename = NULL;
	amroutine->amvalidate = sorted_amvalidate;
	amroutine->ambeginscan = sorted_ambeginscan;
	amroutine->amrescan = sorted_amrescan;
	amroutine->amgettuple = NULL;
	amroutine->amgetbitmap = NULL;
	amroutine->amendscan = sorted_amendscan;
	amroutine->ammarkpos = NULL;
	amroutine->amrestrpos = NULL;
	amroutine->amestimateparallelscan = NULL;
	amroutine->aminitparallelscan = NULL;
	amroutine->amparallelrescan = NULL;

	PG_RETURN_POINTER(amroutine);
}

DECLARE_PG_FUNCTION(ducklake_set_sort) {
	if (PG_ARGISNULL(0))
		elog(ERROR, "table cannot be NULL");
	if (PG_ARGISNULL(1))
		elog(ERROR, "sorted_by cannot be NULL");

	Oid relid = PG_GETARG_OID(0);
	pgducklake::EnsureDuckLakeTable(relid);

	ArrayType *arr = PG_GETARG_ARRAYTYPE_P(1);
	if (ARR_NDIM(arr) == 0)
		elog(ERROR, "sorted_by cannot be empty");

	int nelems;
	Datum *elems;
	bool *nulls;
	deconstruct_array(arr, TEXTOID, -1, false, TYPALIGN_INT, &elems, &nulls, &nelems);

	if (nelems == 0)
		elog(ERROR, "sorted_by cannot be empty");

	/* Each element is a sort key in SQL syntax, e.g. "a DESC NULLS LAST". */
	StringInfoData spec;
	initStringInfo(&spec);
	for (int i = 0; i < nelems; i++) {
		if (nulls[i])
			elog(ERROR, "sort key cannot be NULL");
		if (i > 0)
			appendStringInfoString(&spec, ", ");
		appendStringInfoString(&spec, text_to_cstring(DatumGetTextPP(elems[i])));
	}

	char *query = psprintf("ALTER TABLE %s SET SORTED BY (%s)", pgducklake_relation_name(relid), spec.data);

	pgducklake::QueryInWorker(query);

	SPI_connect();
	bool save_in_metadata_sync = pgducklake::in_metadata_sync;
	pgducklake::in_metadata_sync = true;
	PG_TRY();
	{
		pgducklake::CreateSortedIndexForTable(relid, spec.data);
	}
	PG_FINALLY();
	{
		pgducklake::in_metadata_sync = save_in_metadata_sync;
	}
	PG_END_TRY();
	SPI_finish();

	PG_RETURN_VOID();
}

DECLARE_PG_FUNCTION(ducklake_reset_sort) {
	if (PG_ARGISNULL(0))
		elog(ERROR, "table cannot be NULL");

	Oid relid = PG_GETARG_OID(0);
	pgducklake::EnsureDuckLakeTable(relid);

	char *query = psprintf("ALTER TABLE %s RESET SORTED BY", pgducklake_relation_name(relid));

	pgducklake::QueryInWorker(query);

	SPI_connect();
	bool save_in_metadata_sync = pgducklake::in_metadata_sync;
	pgducklake::in_metadata_sync = true;
	PG_TRY();
	{
		pgducklake::DropSortedIndexForTable(relid);
	}
	PG_FINALLY();
	{
		pgducklake::in_metadata_sync = save_in_metadata_sync;
	}
	PG_END_TRY();
	SPI_finish();

	PG_RETURN_VOID();
}

} /* extern "C" */

namespace pgducklake {

namespace {

/* Append a raw index expression as DuckDB SQL. */
void
AppendNodeSQL(StringInfo buf, Node *node) {
	if (node == NULL)
		return;

	switch (nodeTag(node)) {
	case T_ColumnRef: {
		ColumnRef *cr = (ColumnRef *)node;
		ListCell *lc;
		bool first = true;
		foreach (lc, cr->fields) {
			if (!first)
				appendStringInfoChar(buf, '.');
			first = false;
			Node *field = (Node *)lfirst(lc);
			if (IsA(field, String))
				appendStringInfoString(buf, duckdb::SQLIdentifier::ToString(strVal(field)).c_str());
		}
		return;
	}
	case T_FuncCall: {
		FuncCall *fc = (FuncCall *)node;
		ListCell *lc;
		bool first = true;
		foreach (lc, fc->funcname) {
			if (!first)
				appendStringInfoChar(buf, '.');
			first = false;
			appendStringInfoString(buf, duckdb::SQLIdentifier::ToString(strVal(lfirst(lc))).c_str());
		}
		appendStringInfoChar(buf, '(');
		first = true;
		foreach (lc, fc->args) {
			if (!first)
				appendStringInfoString(buf, ", ");
			first = false;
			AppendNodeSQL(buf, (Node *)lfirst(lc));
		}
		appendStringInfoChar(buf, ')');
		return;
	}
	case T_A_Const: {
		A_Const *ac = (A_Const *)node;
#if PG_VERSION_NUM >= 150000
		if (ac->isnull)
			appendStringInfoString(buf, "NULL");
		else if (IsA(&ac->val, Integer))
			appendStringInfo(buf, "%d", ac->val.ival.ival);
		else if (IsA(&ac->val, Float))
			appendStringInfoString(buf, ac->val.fval.fval);
		else if (IsA(&ac->val, String))
			appendStringInfoString(buf, duckdb::SQLString::ToString(ac->val.sval.sval).c_str());
		else
			appendStringInfoString(buf, "NULL");
#else
		switch (ac->val.type) {
		case T_Integer:
			appendStringInfo(buf, "%d", intVal(&ac->val));
			break;
		case T_Float:
			appendStringInfoString(buf, strVal(&ac->val));
			break;
		case T_String:
			appendStringInfoString(buf, duckdb::SQLString::ToString(strVal(&ac->val)).c_str());
			break;
		default:
			appendStringInfoString(buf, "NULL");
			break;
		}
#endif
		return;
	}
	case T_TypeCast: {
		TypeCast *tc = (TypeCast *)node;
		AppendNodeSQL(buf, tc->arg);
		appendStringInfoString(buf, "::");
		ListCell *lc;
		bool first = true;
		foreach (lc, tc->typeName->names) {
			Node *n = (Node *)lfirst(lc);
			if (IsA(n, String)) {
				if (strcmp(strVal(n), "pg_catalog") == 0)
					continue;
				if (!first)
					appendStringInfoChar(buf, '.');
				first = false;
				appendStringInfoString(buf, strVal(n));
			}
		}
		return;
	}
	default:
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("unsupported expression type in index key")));
	}
}

struct WorkerError {
	const char *message; /* palloc'd, or nullptr when the statement succeeded */
	pg::ErrorFields fields;
};

/* Run a DuckDB statement; the caller reports a failure once it is outside the catch block. */
WorkerError
TryQueryInWorker(const char *query) {
	WorkerError error = {nullptr, {0, nullptr, nullptr}};
	try {
		QueryInWorker(query);
	} catch (const std::exception &e) {
		error.message = pstrdup(DuckDBErrorMessage(e).c_str());
		error.fields = pg::GetErrorFields(e);
	}
	return error;
}

} // anonymous namespace

std::string
GetCreateSortedIndexDef(IndexStmt *stmt) {
	if (stmt->concurrent)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("CONCURRENTLY is not supported for ducklake_sorted indexes")));
	if (stmt->unique)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("UNIQUE is not supported for ducklake_sorted indexes")));
	if (stmt->whereClause)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("WHERE clause is not supported for ducklake_sorted indexes")));
	if (list_length(stmt->indexIncludingParams) > 0)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("INCLUDE is not supported for ducklake_sorted indexes")));
	if (stmt->tableSpace)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("TABLESPACE is not supported for ducklake_sorted indexes")));

	Oid relid = RangeVarGetRelid(stmt->relation, AccessShareLock, false);
	Relation rel = relation_open(relid, AccessShareLock);
	bool is_ducklake = IsDucklakeRelation(rel);
	relation_close(rel, AccessShareLock);

	if (!is_ducklake)
		ereport(ERROR, (errcode(ERRCODE_WRONG_OBJECT_TYPE),
		                errmsg("table \"%s\" is not a DuckLake table", get_rel_name(relid))));

	StringInfoData query;
	initStringInfo(&query);
	appendStringInfo(&query, "ALTER TABLE %s SET SORTED BY (", pgducklake_relation_name(relid));

	ListCell *lc;
	bool first = true;
	foreach (lc, stmt->indexParams) {
		IndexElem *elem = (IndexElem *)lfirst(lc);

		if (elem->collation != NIL)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			                errmsg("COLLATE is not supported for ducklake_sorted indexes")));
		if (elem->opclass != NIL) {
			if (list_length(elem->opclass) != 2 || strcmp(strVal(linitial(elem->opclass)), PGDUCKLAKE_PG_SCHEMA) != 0)
				ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				                errmsg("custom opclass is not supported for ducklake_sorted indexes")));
		}

		if (!first)
			appendStringInfoString(&query, ", ");
		first = false;

		if (elem->name)
			appendStringInfoString(&query, duckdb::SQLIdentifier::ToString(elem->name).c_str());
		else if (elem->expr)
			AppendNodeSQL(&query, elem->expr);
		else
			ereport(ERROR,
			        (errcode(ERRCODE_INVALID_OBJECT_DEFINITION), errmsg("index key must be a column or expression")));

		if (elem->ordering == SORTBY_DESC)
			appendStringInfoString(&query, " DESC");
		else
			appendStringInfoString(&query, " ASC");

		if (elem->nulls_ordering == SORTBY_NULLS_FIRST)
			appendStringInfoString(&query, " NULLS FIRST");
		else if (elem->nulls_ordering == SORTBY_NULLS_LAST)
			appendStringInfoString(&query, " NULLS LAST");
	}
	appendStringInfoChar(&query, ')');

	return query.data;
}

void
ApplyCreateSortedIndex(const std::string &query) {
	if (in_metadata_sync)
		return;

	elog(DEBUG1, "ducklake_sorted: %s", query.c_str());

	PushActiveSnapshot(GetTransactionSnapshot());
	WorkerError error = TryQueryInWorker(query.c_str());
	PopActiveSnapshot();
	if (error.message)
		ereport(ERROR, (pg::AddErrorFields(error.fields), errmsg("failed to set sort order: %s", error.message)));
}

namespace {

void
CollectSortedIndexDrops(DropStmt *drop, List **index_oids, List **table_oids) {
	if (drop->removeType != OBJECT_INDEX)
		return;

	Oid am_oid = get_am_oid(PGDUCKLAKE_SORTED_AM, true);
	if (!OidIsValid(am_oid))
		return;

	ListCell *lc;
	foreach (lc, drop->objects) {
		List *name = (List *)lfirst(lc);
		RangeVar *rv = makeRangeVarFromNameList(name);
		Oid index_oid = RangeVarGetRelid(rv, AccessShareLock, drop->missing_ok);
		if (!OidIsValid(index_oid))
			continue;

		HeapTuple tp = SearchSysCache1(RELOID, ObjectIdGetDatum(index_oid));
		if (!HeapTupleIsValid(tp))
			continue;

		Form_pg_class classForm = (Form_pg_class)GETSTRUCT(tp);
		Oid relam = classForm->relam;
		ReleaseSysCache(tp);

		if (relam != am_oid)
			continue;

		*index_oids = lappend_oid(*index_oids, index_oid);
		*table_oids = lappend_oid(*table_oids, IndexGetRelation(index_oid, false));
	}
}

} // anonymous namespace

std::vector<SortedIndexDrop>
FindSortedIndexDrops(DropStmt *drop) {
	List *index_oids = NIL;
	List *table_oids = NIL;
	CollectSortedIndexDrops(drop, &index_oids, &table_oids);

	/* The vector is built last: no PostgreSQL call may raise an error over it. */
	std::vector<SortedIndexDrop> result;
	ListCell *index_cell;
	ListCell *table_cell;
	forboth(index_cell, index_oids, table_cell, table_oids) {
		result.push_back({lfirst_oid(index_cell), lfirst_oid(table_cell)});
	}
	return result;
}

void
DropSortedIndexForTable(Oid relid) {
	Oid sorted_am_oid = get_am_oid(PGDUCKLAKE_SORTED_AM, true);
	if (!OidIsValid(sorted_am_oid))
		return;

	char *sql = psprintf(R"(
		SELECT c.oid FROM pg_catalog.pg_index i
		JOIN pg_catalog.pg_class c ON i.indexrelid = c.oid
		WHERE i.indrelid = %u AND c.relam = %u
		)",
	                     relid, sorted_am_oid);
	if (SPI_exec(sql, 0) != SPI_OK_SELECT)
		return;

	/* DROP INDEX replaces SPI_tuptable; these rows stay valid until SPI_finish. */
	SPITupleTable *rows = SPI_tuptable;
	uint64 nrows = SPI_processed;
	for (uint64 i = 0; i < nrows; ++i) {
		bool isnull;
		Oid idx_oid = DatumGetObjectId(SPI_getbinval(rows->vals[i], rows->tupdesc, 1, &isnull));
		if (isnull)
			continue;
		char *index_name =
		    quote_qualified_identifier(get_namespace_name(get_rel_namespace(idx_oid)), get_rel_name(idx_oid));
		SPI_exec(psprintf("DROP INDEX %s", index_name), 0);
	}
}

void
CreateSortedIndexForTable(Oid relid, const char *sort_spec) {
	if (!OidIsValid(get_am_oid(PGDUCKLAKE_SORTED_AM, true)))
		return;

	DropSortedIndexForTable(relid);

	char *sql = psprintf("CREATE INDEX ON %s USING ducklake_sorted (%s)",
	                     quote_qualified_identifier(get_namespace_name(get_rel_namespace(relid)), get_rel_name(relid)),
	                     sort_spec);
	elog(DEBUG1, "Sorted index sync: %s", sql);
	int ret = SPI_exec(sql, 0);
	if (ret != SPI_OK_UTILITY)
		elog(ERROR, "SPI_exec CREATE INDEX failed: %s", SPI_result_code_string(ret));
}

/* Called from the utility hook after PostgreSQL has executed the DROP INDEX. */
void
HandleDropSortedIndex(const std::vector<SortedIndexDrop> &drops) {
	if (drops.empty() || in_metadata_sync)
		return;

	PushActiveSnapshot(GetTransactionSnapshot());

	for (auto &drop : drops) {
		char *query = psprintf("ALTER TABLE %s RESET SORTED BY", pgducklake_relation_name(drop.table_oid));
		elog(DEBUG1, "ducklake_sorted drop: %s", query);

		WorkerError error = TryQueryInWorker(query);
		if (error.message) {
			PopActiveSnapshot();
			ereport(ERROR, (pg::AddErrorFields(error.fields), errmsg("failed to reset sort order: %s", error.message)));
		}
	}
	PopActiveSnapshot();
}

namespace {

/* The table column a DuckDB sort expression names, or NULL when it is not a plain reference to a column that
 * ducklake_sorted can index. */
const char *
SortKeyColumn(Oid relid, const char *expression) {
	StringInfoData name;
	initStringInfo(&name);
	if (expression[0] == '"') {
		const char *p = expression + 1;
		for (; *p && (*p != '"' || *++p == '"'); p++)
			appendStringInfoChar(&name, *p);
		/* p is past the closing quote, or at the end of an unterminated name */
		if (*p != '\0' || p[-1] != '"' || name.len == 0)
			return NULL;
	} else {
		if (strspn(expression, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_") != strlen(expression))
			return NULL;
		appendStringInfoString(&name, expression);
	}

	/* DuckDB matches column names without regard to case. */
	const char *column = NULL;
	Relation rel = relation_open(relid, AccessShareLock);
	TupleDesc desc = RelationGetDescr(rel);
	for (int i = 0; i < desc->natts; i++) {
		Form_pg_attribute attr = TupleDescAttr(desc, i);
		if (attr->attisdropped || pg_strcasecmp(NameStr(attr->attname), name.data) != 0)
			continue;
		if (!OidIsValid(GetDefaultOpClass(attr->atttypid, get_am_oid(PGDUCKLAKE_SORTED_AM, false))))
			continue;
		column = pstrdup(NameStr(attr->attname));
		if (strcmp(column, name.data) == 0)
			break;
	}
	relation_close(rel, AccessShareLock);
	return column;
}

/* Index the table on the sort keys in idx_cols, or on nothing when a key is unmirrored; then empty idx_cols. */
void
CreateSyncedSortedIndex(Oid relid, StringInfo idx_cols, const char *unmirrored) {
	if (OidIsValid(relid) && unmirrored) {
		DropSortedIndexForTable(relid);
		ereport(
		    WARNING,
		    (errmsg("sort key \"%s\" of DuckLake table \"%s\" is not mirrored as a ducklake_sorted index", unmirrored,
		            quote_qualified_identifier(get_namespace_name(get_rel_namespace(relid)), get_rel_name(relid))),
		     errdetail("Only sort keys made of plain references to columns of an indexable type are mirrored.")));
	} else if (OidIsValid(relid) && idx_cols->len > 0) {
		CreateSortedIndexForTable(relid, idx_cols->data);
	}
	resetStringInfo(idx_cols);
}

} // anonymous namespace

/* sid is NULL to sync all current sort keys.
 * Caller must have an active SPI connection with in_metadata_sync = true. */
void
SyncSortKeys(const char *sid) {
	const char *metadata = MetadataSchemaIdentifier();

	/* New sort keys set */
	char *query = psprintf(R"(
		SELECT s.schema_name, t.table_name,
		       se.expression, se.sort_direction, se.null_order
		FROM %s.ducklake_sort_info si
		JOIN %s.ducklake_sort_expression se USING (sort_id)
		JOIN %s.ducklake_table t ON si.table_id = t.table_id
		JOIN %s.ducklake_schema s ON t.schema_id = s.schema_id
		WHERE %s
		  AND t.end_snapshot IS NULL
		  AND s.end_snapshot IS NULL
		ORDER BY t.table_id, se.sort_key_index
		)",
	                       metadata, metadata, metadata, metadata,
	                       sid ? psprintf("si.begin_snapshot = %s", sid) : "si.end_snapshot IS NULL");

	int ret = SPI_exec(query, 0);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_exec failed: %s", SPI_result_code_string(ret));

	/* Later statements replace SPI_tuptable; these rows stay valid until SPI_finish. */
	SPITupleTable *sort_keys = SPI_tuptable;
	uint64 nsort_keys = SPI_processed;

	/* Sort keys reset */
	query = psprintf(R"(
		SELECT DISTINCT s.schema_name, t.table_name
		FROM %s.ducklake_sort_info si
		JOIN %s.ducklake_table t ON si.table_id = t.table_id
		JOIN %s.ducklake_schema s ON t.schema_id = s.schema_id
		WHERE si.end_snapshot = %s
		  AND t.end_snapshot IS NULL
		  AND s.end_snapshot IS NULL
		  AND NOT EXISTS (
		    SELECT 1 FROM %s.ducklake_sort_info si2
		    WHERE si2.table_id = si.table_id
		      AND si2.begin_snapshot = %s
		  )
		)",
	                 metadata, metadata, metadata, sid ? sid : "NULL", metadata, sid ? sid : "NULL");

	ret = SPI_exec(query, 0);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_exec failed: %s", SPI_result_code_string(ret));

	SPITupleTable *resets = SPI_tuptable;
	uint64 nresets = SPI_processed;

	const char *prev_schema = "";
	const char *prev_table = "";
	Oid relid = InvalidOid;
	const char *unmirrored = NULL;
	StringInfoData idx_cols;
	initStringInfo(&idx_cols);
	for (uint64 i = 0; i < nsort_keys; ++i) {
		HeapTuple tup = sort_keys->vals[i];
		TupleDesc td = sort_keys->tupdesc;
		char *v;
		v = SPI_getvalue(tup, td, 1);
		const char *schema_name = v ? v : "";
		v = SPI_getvalue(tup, td, 2);
		const char *table_name = v ? v : "";
		v = SPI_getvalue(tup, td, 3);
		const char *expression = v ? v : "";
		v = SPI_getvalue(tup, td, 4);
		const char *direction = v ? v : "ASC";
		const char *null_order = SPI_getvalue(tup, td, 5);

		if (strcmp(schema_name, prev_schema) != 0 || strcmp(table_name, prev_table) != 0) {
			CreateSyncedSortedIndex(relid, &idx_cols, unmirrored);
			prev_schema = schema_name;
			prev_table = table_name;
			Oid nsp_oid = get_namespace_oid(schema_name, true);
			relid = OidIsValid(nsp_oid) ? get_relname_relid(table_name, nsp_oid) : InvalidOid;
			if (OidIsValid(relid) && !IsDucklakeRelation(relid))
				relid = InvalidOid;
			unmirrored = NULL;
		}
		if (!OidIsValid(relid) || unmirrored)
			continue;

		const char *column = SortKeyColumn(relid, expression);
		if (!column) {
			unmirrored = expression;
			continue;
		}

		if (idx_cols.len > 0)
			appendStringInfoString(&idx_cols, ", ");
		appendStringInfo(&idx_cols, "%s %s", quote_identifier(column), strcmp(direction, "DESC") == 0 ? "DESC" : "ASC");
		if (null_order && strcmp(null_order, "NULLS_FIRST") == 0)
			appendStringInfoString(&idx_cols, " NULLS FIRST");
		else if (null_order && strcmp(null_order, "NULLS_LAST") == 0)
			appendStringInfoString(&idx_cols, " NULLS LAST");
	}
	CreateSyncedSortedIndex(relid, &idx_cols, unmirrored);

	for (uint64 i = 0; i < nresets; ++i) {
		char *schema = SPI_getvalue(resets->vals[i], resets->tupdesc, 1);
		char *table = SPI_getvalue(resets->vals[i], resets->tupdesc, 2);
		if (!schema || !table)
			continue;
		Oid nsp_oid = get_namespace_oid(schema, true);
		if (!OidIsValid(nsp_oid))
			continue;
		Oid relid = get_relname_relid(table, nsp_oid);
		if (OidIsValid(relid) && IsDucklakeRelation(relid))
			DropSortedIndexForTable(relid);
	}
}

} // namespace pgducklake
