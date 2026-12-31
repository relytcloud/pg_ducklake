/*
 * Expose DuckLake's global ducklake_<name>(catalog, ...) functions under clean
 * PG names in the `ducklake` schema, keyed off the routing of
 * system.main.<name>(...). Two bridges: DuckDB macros for overload-free
 * mappings and variant extraction, and TableFunctionSets for overloaded
 * signatures macros can't express.
 *
 * The PG-side SQL stubs never run; the hooks route to DuckDB first. Each stub's
 * prosrc marker is either ducklake_only_function (route as-is: functions via
 * the planner hook, CALL procedures via the utility hook) or
 * ducklake_function_mapping (a regclass overload the planner first rewrites to
 * its (schema_name, table_name) form, then routes).
 */

#include "pgducklake/catalog/functions.hpp"
#include "pgducklake/catalog/ducklake_table.hpp"
#include "pgducklake/constants.hpp"
#include "pgducklake/types/ducklake_types.hpp"
#include "pgducklake/worker/duckdb_manager.hpp"
#include "pgducklake/worker/duckdb_worker.hpp"
#include "pgducklake/worker/file_access.hpp"
#include "pgducklake/worker/time_travel.hpp"

#include <cstring>
#include <map>
#include <string>
#include <vector>

#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp>
#include <duckdb/catalog/default/default_functions.hpp>
#include <duckdb/catalog/default/default_table_functions.hpp>
#include <duckdb/common/local_file_system.hpp>
#include <duckdb/common/sql_identifier.hpp>
#include <duckdb/common/string_util.hpp>
#include <duckdb/common/types/interval.hpp>
#include <duckdb/common/types/timestamp.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/main/extension/extension_loader.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>
#include <duckdb/parser/parsed_data/create_table_function_info.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/logical_operator.hpp>

extern "C" {
#include "postgres.h"

#include "access/htup_details.h"
#include "access/table.h"
#include "catalog/namespace.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "commands/defrem.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "nodes/execnodes.h"
#include "tcop/utility.h"
#include "utils/acl.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/syscache.h"
}

namespace pgducklake {

using namespace duckdb;

// Deprecated: creating an inlined data table ahead of the first insert. Released SQL scripts create it as a
// passthrough function, so it is never routed and its stubs return nothing.
static const char *const DEPRECATED_ENSURE_INLINED = "ensure_inlined_data_table";

// True for ducklake-schema objects with prosrc='ducklake_only_function'. The
// cached schema OID is checked first so the prosrc read is skipped for the many
// non-ducklake functions in a query.
bool
IsDucklakeOnlyFunction(Oid funcid) {
	Oid ducklake_nsp = DucklakeNamespaceOid();
	if (!OidIsValid(ducklake_nsp))
		return false;
	HeapTuple tp = SearchSysCache1(PROCOID, ObjectIdGetDatum(funcid));
	if (!HeapTupleIsValid(tp))
		return false;
	Form_pg_proc proc = (Form_pg_proc)GETSTRUCT(tp);
	if (proc->pronamespace != ducklake_nsp || std::strcmp(NameStr(proc->proname), DEPRECATED_ENSURE_INLINED) == 0) {
		ReleaseSysCache(tp);
		return false;
	}
	bool isnull;
	Datum prosrc_datum = SysCacheGetAttr(PROCOID, tp, Anum_pg_proc_prosrc, &isnull);
	if (isnull) {
		ReleaseSysCache(tp);
		return false;
	}
	char *prosrc_str = TextDatumGetCString(prosrc_datum);
	ReleaseSysCache(tp);
	return std::strcmp(prosrc_str, "ducklake_only_function") == 0;
}

static std::vector<std::string>
DataFilePaths(FunctionCallInfo fcinfo, bool is_list) {
	Datum path = PG_GETARG_DATUM(1);
	bool path_null = false;
	Datum *elements = &path;
	bool *nulls = &path_null;
	int count = 1;
	if (is_list)
		deconstruct_array((::ArrayType *)PG_DETOAST_DATUM(path), TEXTOID, -1, false, TYPALIGN_INT, &elements, &nulls,
		                  &count);
	std::vector<std::string> paths;
	for (int i = 0; i < count; i++) {
		if (nulls[i])
			ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED), errmsg("paths must not contain NULL")));
		paths.push_back(TextDatumGetCString(elements[i]));
		// The table owns the file from now on: maintenance deletes it once it is compacted away.
		CheckPathAccess(paths.back(), FILE_ACCESS_WRITE, "add a server file to a DuckLake table");
	}
	return paths;
}

// The spellings under which the catalog may know `file`; the first one is the same for all of them.
static std::vector<std::string>
FileSpellings(const std::string &file) {
	static const std::vector<std::vector<std::string>> aliases = {{"s3://", "s3a://", "s3n://"}, {"gs://", "gcs://"}};
	for (auto &schemes : aliases) {
		for (auto &scheme : schemes) {
			if (!StringUtil::StartsWith(file, scheme))
				continue;
			std::vector<std::string> spellings;
			for (auto &alias : schemes)
				spellings.push_back(alias + file.substr(scheme.size()));
			return spellings;
		}
	}
	if (FileSystem::IsRemoteFile(file))
		return {file};
	return {LocalFileSystem().CanonicalizePath(file, nullptr), file};
}

// ERROR if the catalog knows one of the files: deletes would miss rows, and one owner would delete it for both.
static void
RejectKnownDataFiles(const std::vector<std::string> &files) {
	std::map<std::string, std::string> remote_files;
	std::vector<Datum> spellings;
	for (auto &file : files) {
		auto names = FileSpellings(file);
		for (auto &name : names)
			spellings.push_back(CStringGetTextDatum(name.c_str()));
		// DuckLake skips a file that is listed twice, but compares remote paths as text.
		if (FileSystem::IsRemoteFile(file)) {
			auto &first = remote_files.emplace(names[0], file).first->second;
			if (first != file)
				ereport(ERROR, (errcode(ERRCODE_DUPLICATE_OBJECT),
				                errmsg("\"%s\" and \"%s\" are the same file", first.c_str(), file.c_str())));
		}
	}
	Oid argtype = TEXTARRAYOID;
	Datum arg =
	    PointerGetDatum(construct_array(spellings.data(), (int)spellings.size(), TEXTOID, -1, false, TYPALIGN_INT));

	SPI_connect();
	int ret = SPI_execute_with_args(R"(
WITH root AS (
    SELECT value AS path FROM ducklake.ducklake_metadata WHERE key = 'data_path' AND scope IS NULL
), tables AS (
    SELECT t.table_id,
           CASE WHEN t.path IS NOT NULL AND NOT t.path_is_relative THEN ''
                WHEN s.path IS NOT NULL AND NOT s.path_is_relative THEN s.path
                ELSE root.path || coalesce(s.path, '') END || coalesce(t.path, '') AS path
    FROM ducklake.ducklake_table t JOIN ducklake.ducklake_schema s USING (schema_id), root
), known AS (
    SELECT CASE WHEN f.path_is_relative THEN t.path ELSE '' END || f.path AS path
    FROM ducklake.ducklake_data_file f JOIN tables t USING (table_id)
    UNION ALL
    SELECT CASE WHEN f.path_is_relative THEN t.path ELSE '' END || f.path
    FROM ducklake.ducklake_delete_file f JOIN tables t USING (table_id)
    UNION ALL
    SELECT CASE WHEN f.path_is_relative THEN root.path ELSE '' END || f.path
    FROM ducklake.ducklake_files_scheduled_for_deletion f, root
)
SELECT path FROM known WHERE path = ANY ($1) LIMIT 1)",
	                                1, &argtype, &arg, NULL, true, 1);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "could not look up data files: %s", SPI_result_code_string(ret));
	if (SPI_processed > 0)
		ereport(ERROR,
		        (errcode(ERRCODE_DUPLICATE_OBJECT),
		         errmsg("file \"%s\" already belongs to a DuckLake table",
		                SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1)),
		         errdetail("A file stays with its table until its snapshots are expired and it is cleaned up.")));
	SPI_finish();
}

static void
AddDataFiles(FunctionCallInfo fcinfo, bool is_list) {
	if (PG_ARGISNULL(0) || PG_ARGISNULL(1))
		ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED), errmsg("table and path must not be NULL")));
	PreventCommandIfReadOnly("ducklake.add_data_files()");

	Oid relid = PG_GETARG_OID(0);
	::Relation rel = table_open(relid, RowExclusiveLock);
	if (rel->rd_rel->relam != get_am_oid("ducklake", false))
		ereport(ERROR, (errcode(ERRCODE_WRONG_OBJECT_TYPE),
		                errmsg("table \"%s\" is not a DuckLake table", RelationGetRelationName(rel))));
	AclResult acl = pg_class_aclcheck(relid, GetUserId(), ACL_INSERT);
	if (acl != ACLCHECK_OK)
		aclcheck_error(acl, OBJECT_TABLE, RelationGetRelationName(rel));
	RejectUnsupportedInsertTarget(rel);

	std::vector<std::string> patterns = DataFilePaths(fcinfo, is_list);
	std::string paths;
	for (auto &pattern : patterns)
		paths += (paths.empty() ? "" : ", ") + SQLString::ToString(pattern);
	paths = "[" + paths + "]::VARCHAR[]";

	std::string query = "CALL ducklake_add_data_files(";
	query += SQLString::ToString(BackendCatalogName());
	query += ", " + SQLString::ToString(RelationGetRelationName(rel));
	query += ", " + paths;
	query += ", schema => " + SQLString::ToString(get_namespace_name(RelationGetNamespace(rel)));
	const char *options[] = {"allow_missing", "ignore_extra_columns", "hive_partitioning"};
	for (int i = 0; i < 3; i++) {
		if (!PG_ARGISNULL(i + 2))
			query += std::string(", ") + options[i] + " => " + (PG_GETARG_BOOL(i + 2) ? "true" : "false");
	}
	query += ")";
	table_close(rel, NoLock);

	// DuckLake reads every Parquet file below a path that is a directory, which glob() does not list: such
	// files would skip the check below, so a path has to match files itself.
	std::vector<std::string> files;
	for (auto &pattern : patterns) {
		size_t matched = files.size();
		try {
			auto result = QueryInWorker("SELECT file FROM glob(" + SQLString::ToString(pattern) + ")", false, false,
			                            nullptr, false);
			for (auto &row : *result)
				files.push_back(row.GetValue<std::string>(0));
		} catch (const std::exception &e) {
			ereport(ERROR, (DuckDBErrorFields(e), errmsg("%s", DuckDBErrorMessage(e).c_str())));
		}
		if (files.size() == matched)
			ereport(ERROR, (errcode(ERRCODE_UNDEFINED_FILE), errmsg("no file matches \"%s\"", pattern.c_str()),
			                errdetail("A path names a file or is a glob; a directory is not read.")));
	}
	RejectKnownDataFiles(files);
	try {
		QueryInWorker(query, false, false, nullptr, false);
	} catch (const std::exception &e) {
		ereport(ERROR, (DuckDBErrorFields(e), errmsg("%s", DuckDBErrorMessage(e).c_str())));
	}
}

} // namespace pgducklake

// Marker stub: routing to DuckDB happens before fmgr reaches this body, so if
// it ever runs, routing was missed.
#include "pgducklake/pg/cpp_wrapper.hpp"

extern "C" {

static Datum
EmptySet(FunctionCallInfo fcinfo) {
	ReturnSetInfo *rsinfo = (ReturnSetInfo *)fcinfo->resultinfo;
	if (!rsinfo || !IsA(rsinfo, ReturnSetInfo) || !(rsinfo->allowedModes & SFRM_Materialize)) {
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("set-valued function called in context that cannot accept a set")));
	}
	rsinfo->returnMode = SFRM_Materialize;
	return (Datum)0;
}

static bool
IsDeprecatedEnsureInlined(FunctionCallInfo fcinfo) {
	char *name = get_func_name(fcinfo->flinfo->fn_oid);
	return name && std::strcmp(name, pgducklake::DEPRECATED_ENSURE_INLINED) == 0;
}

DECLARE_PG_FUNCTION(ducklake_only_function) {
	if (IsDeprecatedEnsureInlined(fcinfo)) {
		return EmptySet(fcinfo);
	}
	char *name = DatumGetCString(DirectFunctionCall1(regprocout, ObjectIdGetDatum(fcinfo->flinfo->fn_oid)));
	elog(ERROR, "'%s' only works with DuckDB execution", name);
}

// Marker stub for regclass overloads: the planner rewrites these to their
// (schema_name, table_name) form before routing, so firing means the rewrite
// was missed.
DECLARE_PG_FUNCTION(ducklake_function_mapping) {
	if (IsDeprecatedEnsureInlined(fcinfo)) {
		return EmptySet(fcinfo);
	}
	ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR), errmsg("regclass function was not rewritten by planner hook"),
	                errhint("Use the (schema_name text, table_name text) form "
	                        "for dynamic table references.")));
	PG_RETURN_NULL();
}

DECLARE_PG_FUNCTION(ducklake_add_data_file) {
	pgducklake::AddDataFiles(fcinfo, false);
	PG_RETURN_VOID();
}

DECLARE_PG_FUNCTION(ducklake_add_data_files) {
	pgducklake::AddDataFiles(fcinfo, true);
	PG_RETURN_VOID();
}

// Statistics functions of the removed native writer. Released SQL scripts create them, so they stay and report
// nothing.
PG_FUNCTION_INFO_V1(ducklake_direct_insert_stats);
Datum
ducklake_direct_insert_stats(PG_FUNCTION_ARGS) {
	return EmptySet(fcinfo);
}

PG_FUNCTION_INFO_V1(ducklake_reset_direct_insert_stats);
Datum
ducklake_reset_direct_insert_stats(PG_FUNCTION_ARGS) {
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(ducklake_native_writer_stats);
Datum
ducklake_native_writer_stats(PG_FUNCTION_ARGS) {
	return EmptySet(fcinfo);
}

PG_FUNCTION_INFO_V1(ducklake_reset_native_writer_stats);
Datum
ducklake_reset_native_writer_stats(PG_FUNCTION_ARGS) {
	PG_RETURN_VOID();
}
}

namespace pgducklake {

// Wrapper table macros: system.main.<name>(...) expands to
// ducklake_<name>(catalog, ...); pgducklake_catalog() folds to SessionCatalogName.
// clang-format off
static const DefaultTableMacro pgducklake_wrapper_macros[] = {
  // catalog-level functions (no table arg)
  {DEFAULT_SCHEMA, "snapshots", {nullptr}, {{nullptr, nullptr}},
   "FROM ducklake_snapshots(pgducklake_catalog())"},
  {DEFAULT_SCHEMA, "current_snapshot", {nullptr}, {{nullptr, nullptr}},
   "FROM ducklake_current_snapshot(pgducklake_catalog())"},
  {DEFAULT_SCHEMA, "last_committed_snapshot", {nullptr}, {{nullptr, nullptr}},
   "FROM ducklake_last_committed_snapshot(pgducklake_catalog())"},
  {DEFAULT_SCHEMA, "table_info", {nullptr}, {{nullptr, nullptr}},
   "FROM ducklake_table_info(pgducklake_catalog())"},
  {DEFAULT_SCHEMA, "options", {nullptr}, {{nullptr, nullptr}},
   "FROM ducklake_options(pgducklake_catalog())"},
  // maintenance functions (no args)
  {DEFAULT_SCHEMA, "expire_snapshots", {nullptr}, {{nullptr, nullptr}},
   "FROM ducklake_expire_snapshots(pgducklake_catalog())"},
  // table-scoped functions
  {DEFAULT_SCHEMA, "list_files", {"schema_name", "table_name", nullptr}, {{nullptr, nullptr}},
   "FROM ducklake_list_files(pgducklake_catalog(), table_name, schema => schema_name)"},
  // data change feed function with concrete rowid/snapshot_id output columns
  {DEFAULT_SCHEMA, "table_changes",
   {"schema_name", "table_name", "start_snapshot", "end_snapshot", nullptr},
   {{nullptr, nullptr}},
   "FROM ducklake_table_changes(pgducklake_catalog(), schema_name, table_name, start_snapshot, end_snapshot)"},
};
// clang-format on

// Scalar macros. Variant extraction goes through the VARCHAR/JSON
// representation because DuckDB's variant_extract only works on OBJECT variants
// (struct inserts), while PG inserts store variant data as VARCHAR JSON.
// clang-format off
static const DefaultMacro pgducklake_scalar_macros[] = {
  // Virtual column accessors -- expand to bare column references
  {DEFAULT_SCHEMA, "rowid", "() AS rowid"},
  {DEFAULT_SCHEMA, "snapshot_id", "() AS snapshot_id"},
  {DEFAULT_SCHEMA, "filename", "() AS filename"},
  {DEFAULT_SCHEMA, "file_row_number", "() AS file_row_number"},
  {DEFAULT_SCHEMA, "file_index", "() AS file_index"},
  // Variant field extraction
  {DEFAULT_SCHEMA, "pg_variant_extract",
   "(v, k) AS json_extract_string(v::VARCHAR, k)"},
  /* ::VARCHAR needed so DuckDB returns VARCHAR, which PG maps to variant */
  {DEFAULT_SCHEMA, "pg_variant_extract_json",
   "(v, k) AS json_extract(v::VARCHAR, k)::VARCHAR"},
  {DEFAULT_SCHEMA, "pg_variant_extract_idx",
   "(v, i) AS json_extract_string(v::VARCHAR, concat('$[', i, ']'))"},
  {DEFAULT_SCHEMA, "pg_variant_extract_json_idx",
   "(v, i) AS json_extract(v::VARCHAR, concat('$[', i, ']'))::VARCHAR"},
};
// clang-format on

// Overloaded wrappers use TableFunctionSets since DuckDB macros can't
// overload. Each bind looks up the upstream ducklake_<name>, injects the
// catalog constant, sets named parameters, and replaces input.table_function.

/* Look up an upstream ducklake_<name> table function by name and arity. */
static TableFunction
LookupUpstreamFunction(ClientContext &context, const string &ducklake_name,
                       vector<LogicalType> arg_types = {LogicalType::VARCHAR}) {
	auto &catalog = Catalog::GetSystemCatalog(context);
	EntryLookupInfo lookup(CatalogType::TABLE_FUNCTION_ENTRY,
	                       QualifiedName(Identifier(), Identifier(DEFAULT_SCHEMA), Identifier(ducklake_name)));
	auto &entry = catalog.GetEntry(context, lookup).Cast<TableFunctionCatalogEntry>();
	return *entry.functions.GetFunctionByArguments(context, arg_types);
}

/* Stub init/execute -- bind replaces the function pointer before these run. */
static unique_ptr<GlobalTableFunctionState>
UnreachableInit(ClientContext &, TableFunctionInitInput &) {
	throw InternalException("UnreachableInit should never be called");
}

static void
UnreachableExecute(ClientContext &, TableFunctionInput &, DataChunk &) {
	throw InternalException("UnreachableExecute should never be called");
}

static void
RegisterTableFunctionSet(ExtensionLoader &loader, TableFunctionSet &set) {
	loader.RegisterFunction(CreateTableFunctionInfo(set));
}

/* Reset bind input to just the catalog constant (the first positional arg of
 * every ducklake_<name>); the caller then adds overload-specific inputs. */
static void
ResetToCatalogOnly(ClientContext &context, TableFunctionBindInput &input) {
	input.inputs.clear();
	input.inputs.push_back(duckdb::Value(SessionCatalogName(context)));
	input.named_parameters.clear();
}

/* No-args cleanup_old_files/cleanup_orphaned_files pass cleanup_all=true. */
static unique_ptr<FunctionData>
CleanupAllBind(ClientContext &context, TableFunctionBindInput &input, vector<LogicalType> &return_types,
               vector<Identifier> &names, const string &ducklake_name) {
	ResetToCatalogOnly(context, input);
	input.named_parameters[Identifier("cleanup_all")] = duckdb::Value::BOOLEAN(true);

	auto func = LookupUpstreamFunction(context, ducklake_name);
	input.table_function = BoundTableFunction(func);
	return func.bind(context, input, return_types, names);
}

static unique_ptr<FunctionData>
CleanupOldFilesNoArgsBind(ClientContext &context, TableFunctionBindInput &input, vector<LogicalType> &return_types,
                          vector<Identifier> &names) {
	return CleanupAllBind(context, input, return_types, names, "ducklake_cleanup_old_files");
}

static unique_ptr<FunctionData>
CleanupIntervalBind(ClientContext &context, TableFunctionBindInput &input, vector<LogicalType> &return_types,
                    vector<Identifier> &names) {
	auto interval_val = input.inputs[0].GetValue<interval_t>();
	auto now = duckdb::Timestamp::GetCurrentTimestamp();
	auto older_than = duckdb::Interval::Add(now, duckdb::Interval::Invert(interval_val));

	ResetToCatalogOnly(context, input);
	input.named_parameters[Identifier("older_than")] = duckdb::Value::TIMESTAMPTZ(timestamp_tz_t(older_than.value));

	auto func = LookupUpstreamFunction(context, "ducklake_cleanup_old_files");
	input.table_function = BoundTableFunction(func);
	return func.bind(context, input, return_types, names);
}

/* Upstream name differs: cleanup_orphaned_files -> ducklake_delete_orphaned_files. */
static unique_ptr<FunctionData>
OrphanedNoArgsBind(ClientContext &context, TableFunctionBindInput &input, vector<LogicalType> &return_types,
                   vector<Identifier> &names) {
	return CleanupAllBind(context, input, return_types, names, "ducklake_delete_orphaned_files");
}

/*
 * Delegate insertion/deletion feeds directly instead of wrapping them in table
 * macros. Their rowid and snapshot_id fields are virtual columns installed by
 * the replacement DuckLake scan function, and a table macro would hide them.
 */
static unique_ptr<FunctionData>
DataChangeFeedBind(ClientContext &context, TableFunctionBindInput &input, vector<LogicalType> &return_types,
                   vector<Identifier> &names, const string &ducklake_name) {
	auto schema_name = input.inputs[0];
	auto table_name = input.inputs[1];
	auto start_snapshot = input.inputs[2];
	auto end_snapshot = input.inputs[3];
	auto snapshot_type = start_snapshot.type();

	ResetToCatalogOnly(context, input);
	input.inputs.push_back(std::move(schema_name));
	input.inputs.push_back(std::move(table_name));
	input.inputs.push_back(std::move(start_snapshot));
	input.inputs.push_back(std::move(end_snapshot));

	auto func = LookupUpstreamFunction(
	    context, ducklake_name,
	    {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR, snapshot_type, snapshot_type});
	input.table_function = BoundTableFunction(func);
	return func.bind(context, input, return_types, names);
}

static unique_ptr<FunctionData>
TableInsertionsBind(ClientContext &context, TableFunctionBindInput &input, vector<LogicalType> &return_types,
                    vector<Identifier> &names) {
	return DataChangeFeedBind(context, input, return_types, names, "ducklake_table_insertions");
}

static unique_ptr<FunctionData>
TableDeletionsBind(ClientContext &context, TableFunctionBindInput &input, vector<LogicalType> &return_types,
                   vector<Identifier> &names) {
	return DataChangeFeedBind(context, input, return_types, names, "ducklake_table_deletions");
}

static void
RegisterDataChangeFeedSet(ExtensionLoader &loader, const string &name, table_function_bind_t bind) {
	TableFunctionSet set {Identifier(name)};
	for (const auto &snapshot_type : {LogicalType::BIGINT, LogicalType::TIMESTAMP_TZ}) {
		set.AddFunction(TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR, snapshot_type, snapshot_type},
		                              UnreachableExecute, bind, UnreachableInit));
	}
	RegisterTableFunctionSet(loader, set);
}

/*
 * flush_inlined_data, merge_adjacent_files, rewrite_data_files use upstream
 * bind_operator (replaces the whole logical plan). The no-args overload is
 * identical across all three; the (text, text) overload differs in how
 * (schema, table) reach upstream, which also sets the positional arity used to
 * resolve the upstream overload:
 *   - merge/rewrite: (catalog, table_name) positional + schema => named
 *                    -> looked up by {VARCHAR, VARCHAR}
 *   - flush:         (catalog) positional + schema_name => / table_name => named
 *                    -> looked up by {VARCHAR} (the default)
 */
static unique_ptr<LogicalOperator>
BindOpNoArgs(ClientContext &context, TableFunctionBindInput &input, TableIndex bind_index,
             vector<Identifier> &return_names, const string &ducklake_name) {
	ResetToCatalogOnly(context, input);

	auto func = LookupUpstreamFunction(context, ducklake_name);
	input.table_function = BoundTableFunction(func);
	return func.bind_operator(context, input, bind_index, return_names);
}

/* merge/rewrite: upstream signature is (catalog, table_name, schema => ...). */
static unique_ptr<LogicalOperator>
BindOpPositionalTable(ClientContext &context, TableFunctionBindInput &input, TableIndex bind_index,
                      vector<Identifier> &return_names, const string &ducklake_name) {
	auto schema_name = input.inputs[0].GetValue<string>();
	auto table_name = input.inputs[1].GetValue<string>();

	ResetToCatalogOnly(context, input);
	input.inputs.push_back(duckdb::Value(table_name));
	input.named_parameters[Identifier("schema")] = duckdb::Value(schema_name);

	auto func = LookupUpstreamFunction(context, ducklake_name, {LogicalType::VARCHAR, LogicalType::VARCHAR});
	input.table_function = BoundTableFunction(func);
	return func.bind_operator(context, input, bind_index, return_names);
}

/* flush: upstream signature is (catalog, schema_name => ..., table_name => ...). */
static unique_ptr<LogicalOperator>
BindOpNamedTable(ClientContext &context, TableFunctionBindInput &input, TableIndex bind_index,
                 vector<Identifier> &return_names, const string &ducklake_name) {
	auto schema_name = input.inputs[0].GetValue<string>();
	auto table_name = input.inputs[1].GetValue<string>();

	ResetToCatalogOnly(context, input);
	input.named_parameters[Identifier("schema_name")] = duckdb::Value(schema_name);
	input.named_parameters[Identifier("table_name")] = duckdb::Value(table_name);

	// Named params, so the upstream overload resolves on the single positional
	// VARCHAR (catalog) -- the default arity.
	auto func = LookupUpstreamFunction(context, ducklake_name);
	input.table_function = BoundTableFunction(func);
	return func.bind_operator(context, input, bind_index, return_names);
}

/* bind_operator needs plain function pointers, so stamp a no-args/table-args
 * pair per pg function closing over the upstream name and table-arg style. */
#define DEFINE_BIND_OP_SET(prefix, ducklake_name, table_args_helper)                                                   \
	static unique_ptr<LogicalOperator> prefix##NoArgsBind(ClientContext &ctx, TableFunctionBindInput &input,           \
	                                                      TableIndex bind_index, vector<Identifier> &return_names) {   \
		return BindOpNoArgs(ctx, input, bind_index, return_names, ducklake_name);                                      \
	}                                                                                                                  \
	static unique_ptr<LogicalOperator> prefix##TableArgsBind(                                                          \
	    ClientContext &ctx, TableFunctionBindInput &input, TableIndex bind_index, vector<Identifier> &return_names) {  \
		return table_args_helper(ctx, input, bind_index, return_names, ducklake_name);                                 \
	}

DEFINE_BIND_OP_SET(Merge, "ducklake_merge_adjacent_files", BindOpPositionalTable)
DEFINE_BIND_OP_SET(Rewrite, "ducklake_rewrite_data_files", BindOpPositionalTable)
DEFINE_BIND_OP_SET(Flush, "ducklake_flush_inlined_data", BindOpNamedTable)

#undef DEFINE_BIND_OP_SET

static void
RegisterBindOperatorSet(ExtensionLoader &loader, const string &pg_name, table_function_bind_operator_t no_args_bind,
                        table_function_bind_operator_t table_args_bind) {
	TableFunctionSet set {Identifier(pg_name)};

	TableFunction no_args({}, nullptr, nullptr, nullptr);
	no_args.bind_operator = no_args_bind;
	set.AddFunction(no_args);

	TableFunction table_args({LogicalType::VARCHAR, LogicalType::VARCHAR}, nullptr, nullptr, nullptr);
	table_args.bind_operator = table_args_bind;
	set.AddFunction(table_args);

	RegisterTableFunctionSet(loader, set);
}

/* Registers all DuckLake-function bridges. */
void
RegisterDucklakeFunctions(ExtensionLoader &loader) {
	ScalarFunction catalog_name("pgducklake_catalog", {}, LogicalType::VARCHAR, nullptr);
	catalog_name.SetBindExpressionCallback([](FunctionBindExpressionInput &input) -> unique_ptr<Expression> {
		return make_uniq<BoundConstantExpression>(duckdb::Value(SessionCatalogName(input.context)));
	});
	catalog_name.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	loader.RegisterFunction(CreateScalarFunctionInfo(catalog_name));

	for (const auto &macro : pgducklake_wrapper_macros) {
		auto info = DefaultTableFunctionGenerator::CreateTableMacroInfo(macro);
		loader.RegisterFunction(*info);
	}

	for (const auto &macro : pgducklake_scalar_macros) {
		auto info = DefaultFunctionGenerator::CreateInternalMacroInfo(macro);
		loader.RegisterFunction(*info);
	}

	// time_travel(...): built in time_travel.cpp.
	auto time_travel = GetTimeTravelFunctions();
	RegisterTableFunctionSet(loader, time_travel);

	// table_insertions/deletions: preserve the replacement scan's virtual columns.
	RegisterDataChangeFeedSet(loader, "table_insertions", TableInsertionsBind);
	RegisterDataChangeFeedSet(loader, "table_deletions", TableDeletionsBind);

	// cleanup_old_files(): no-args + interval overloads (.bind pattern).
	{
		TableFunctionSet set {Identifier("cleanup_old_files")};
		set.AddFunction(TableFunction({}, UnreachableExecute, CleanupOldFilesNoArgsBind, UnreachableInit));
		set.AddFunction(
		    TableFunction({LogicalType::INTERVAL}, UnreachableExecute, CleanupIntervalBind, UnreachableInit));
		RegisterTableFunctionSet(loader, set);
	}

	// cleanup_orphaned_files(): no-args only (.bind pattern).
	{
		TableFunctionSet set {Identifier("cleanup_orphaned_files")};
		set.AddFunction(TableFunction({}, UnreachableExecute, OrphanedNoArgsBind, UnreachableInit));
		RegisterTableFunctionSet(loader, set);
	}

	// Compaction + flush: bind_operator sets (no-args + (text, text)).
	RegisterBindOperatorSet(loader, "merge_adjacent_files", MergeNoArgsBind, MergeTableArgsBind);
	RegisterBindOperatorSet(loader, "rewrite_data_files", RewriteNoArgsBind, RewriteTableArgsBind);
	RegisterBindOperatorSet(loader, "flush_inlined_data", FlushNoArgsBind, FlushTableArgsBind);
}

} // namespace pgducklake
