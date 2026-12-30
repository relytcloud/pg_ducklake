#include "pgducklake/catalog/ducklake_table.hpp"
#include "pgducklake/worker/duckdb_manager.hpp"
#include "pgducklake/worker/duckdb_worker.hpp"

#include <string>

#include "pgducklake/pg/cpp_wrapper.hpp"

extern "C" {
#include "postgres.h"

#include "catalog/pg_type.h"
#include "fmgr.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/elog.h"

#include "pgducklake/planner/ruleutils.h"
}

extern "C" {

DECLARE_PG_FUNCTION(ducklake_set_partition) {
	if (PG_ARGISNULL(0))
		elog(ERROR, "table cannot be NULL");
	if (PG_ARGISNULL(1))
		elog(ERROR, "partition_by cannot be NULL");

	Oid relid = PG_GETARG_OID(0);
	pgducklake::EnsureDuckLakeTable(relid);

	ArrayType *arr = PG_GETARG_ARRAYTYPE_P(1);
	if (ARR_NDIM(arr) == 0)
		elog(ERROR, "partition_by cannot be empty");

	int nelems;
	Datum *elems;
	bool *nulls;
	deconstruct_array(arr, TEXTOID, -1, false, TYPALIGN_INT, &elems, &nulls, &nelems);

	if (nelems == 0)
		elog(ERROR, "partition_by cannot be empty");

	std::string spec;
	for (int i = 0; i < nelems; i++) {
		if (nulls[i])
			elog(ERROR, "partition key cannot be NULL");
		if (i > 0)
			spec += ", ";
		spec += text_to_cstring(DatumGetTextPP(elems[i]));
	}

	std::string query =
	    std::string("ALTER TABLE ") + pgducklake_relation_name(relid) + " SET PARTITIONED BY (" + spec + ")";

	pgducklake::QueryInWorker(query);

	PG_RETURN_VOID();
}

DECLARE_PG_FUNCTION(ducklake_reset_partition) {
	if (PG_ARGISNULL(0))
		elog(ERROR, "table cannot be NULL");

	Oid relid = PG_GETARG_OID(0);
	pgducklake::EnsureDuckLakeTable(relid);

	std::string query = std::string("ALTER TABLE ") + pgducklake_relation_name(relid) + " RESET PARTITIONED BY";

	pgducklake::QueryInWorker(query);

	PG_RETURN_VOID();
}

} // extern "C"
