/*
 * Shared per-database DuckDB worker: queries are planned and run there, so
 * their backend needs no DuckDB instance; the DuckLake metadata SQL and the
 * rows of the PostgreSQL tables they need come back as RPCs that the
 * dispatching backend answers over SPI, writing the rows of each answer into
 * an arena page the worker lent with the request.
 *
 * The worker attaches the DuckLake once per backend, under a name only that
 * backend's queries use. DuckLake keys its caches by attach, so backends share
 * the engine but never a cached snapshot: what one backend sees inside its
 * transaction cannot reach another, and a backend that aborts such a
 * transaction gets a fresh attach.
 */

#include "pgducklake/catalog/ducklake_fdw.hpp"
#include "pgducklake/catalog/functions.hpp"
#include "pgducklake/catalog/metadata_schema.hpp"
#include "pgducklake/constants.hpp"
#include "pgducklake/guc.hpp"
#include "pgducklake/pg/guards.hpp"
#include "pgducklake/pg/relations.hpp"
#include "pgducklake/planner/planner.hpp"
#include "pgducklake/types/ducklake_types.hpp"
#include "pgducklake/worker/duckdb_manager.hpp"
#include "pgducklake/worker/duckdb_worker.hpp"
#include "pgducklake/worker/file_access.hpp"
#include "pgducklake/worker/metadata_manager.hpp"
#include "pgducklake/worker/order_pushdown_optimizer.hpp"
#include "pgducklake/worker/postgres_scan.hpp"
#include "pgducklake/worker/worker_protocol.hpp"

#include <cerrno>
#include <deque>
#include <exception>
#include <fcntl.h>
#include <fstream>
#include <mutex>
#include <string>
#include <unistd.h>
#include <unordered_map>
#include <utility>
#include <vector>

#include <duckdb/common/error_data.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp>
#include <duckdb/common/exception.hpp>
#include <duckdb/common/sql_identifier.hpp>
#include <duckdb/common/string_util.hpp>
#include <duckdb/common/types/column/column_data_collection.hpp>
#include <duckdb/function/replacement_scan.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/database_manager.hpp>
#include <duckdb/main/extension/extension_loader.hpp>
#include <duckdb/main/extension_helper.hpp>
#include <duckdb/main/settings.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/parser/expression/function_expression.hpp>
#include <duckdb/parser/parsed_data/create_table_function_info.hpp>
#include <duckdb/parser/parsed_data/create_table_info.hpp>
#include <duckdb/parser/tableref/table_function_ref.hpp>
#include <duckdb/main/query_result.hpp>
#include <duckdb/parser/statement/attach_statement.hpp>
#include <duckdb/parser/statement/detach_statement.hpp>
#include <duckdb/parser/statement/pragma_statement.hpp>
#include <duckdb/parser/statement/prepare_statement.hpp>
#include <duckdb/parser/statement/set_statement.hpp>
#include <duckdb/transaction/transaction_context.hpp>
#include <functions/ducklake_table_functions.hpp>
#include <storage/ducklake_catalog.hpp>

extern "C" {
#include "postgres.h"

#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/namespace.h"
#include "commands/trigger.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/parsenodes.h"
#include "storage/procarray.h"
#include "tcop/tcopprot.h"
#include "utils/builtins.h"
#include "utils/elog.h"
#include "utils/inval.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/tuplestore.h"
}

#include "pgducklake/pg/cpp_wrapper.hpp"

namespace pgducklake {

namespace {

/* Session setting of the worker's engine: see SessionConnection. */
constexpr const char *CONNECTION_ID_SETTING = "pgducklake_connection_id";
/* The id of the worker's own connection, which runs no user's statement. */
constexpr uint64_t WORKER_CONNECTION_ID = UINT64_MAX;

/*
 * Reply to a request that yields rows (QUERY, TABLE, ROWS, FETCH). The rows are in the pages lent with the
 * request, as many as the reply's frame says were written; the reply is: status, cursor id (0 once nothing
 * follows), and when the request opened the cursor its statement type and a SCHEMA frame. A reply to a query
 * that failed is the status followed by a QUERY_ERROR frame.
 */
constexpr char ROWS_REPLY_ERROR = 'E';  // the query failed; no page was written
constexpr char ROWS_REPLY_ROWS = 'R';   // rows or none, by the number of pages written
constexpr char ROWS_REPLY_FAILED = 'F'; // pages were written, then the query failed

/*
 * Worker: the rows of a SELECT that the session's backend runs through a
 * cursor. A request lends the backend pages to write the next rows into: one
 * when the cursor opens, then twice as many each time the scan comes back for
 * more, so a scan that stops early reads little ahead. The worker reads a
 * page in place if it may stay referenced, and copies its rows out if not.
 */
class BackendCursor {
public:
	// `throw_errors`: an error of the backend's SQL is thrown; otherwise it is kept as Error().
	BackendCursor(duckdb::ClientContext &session, char kind, const std::string &sql, bool throw_errors = true)
	    : session_(session.shared_from_this()), throw_errors_(throw_errors) {
		Request(session, std::string(1, kind) + sql, true);
	}

	const duckdb::vector<duckdb::LogicalType> &
	Types() const {
		return types_;
	}
	const duckdb::vector<duckdb::Identifier> &
	Names() const {
		return names_;
	}
	duckdb::StatementType
	StatementType() const {
		return statement_type_;
	}
	bool
	Failed() const {
		return error_.HasError();
	}
	const duckdb::ErrorData &
	Error() const {
		return error_;
	}

	// The next rows; none once the cursor is exhausted.
	void
	Scan(duckdb::DataChunk &output) {
		std::lock_guard<std::mutex> lock(mutex_);
		for (;;) {
			if (!rows_.empty()) {
				auto rows = std::move(rows_.front());
				rows_.pop_front();
				if (rows->size() > 0) {
					// The vectors keep the page they were read from, if any.
					output.Reference(*rows);
					return;
				}
				continue;
			}
			if (late_error_.HasError()) {
				Fail(std::move(late_error_));
				return;
			}
			if (id_ == 0) {
				return;
			}
			auto session = session_.lock();
			if (!session) {
				pgducklake::pg::ThrowProtocolError("the duckdb worker session of a backend cursor is gone");
			}
			Request(*session, FetchRequest(), false);
		}
	}

private:
	std::string
	FetchRequest() const {
		return WORKER_REQUEST_FETCH + std::string((const char *)&id_, sizeof(id_));
	}

	void
	Fail(duckdb::ErrorData error) {
		id_ = 0;
		error_ = std::move(error);
		late_error_ = duckdb::ErrorData();
		if (throw_errors_) {
			error_.Throw();
		}
	}

	// One round trip, and more while a serialized chunk is incomplete.
	void
	Request(duckdb::ClientContext &session, std::string request, bool opens) {
		// Rows read while opening wait in the cursor for its first scan.
		bool keeps_rows = opens;
		for (;;) {
			pgducklake::SessionPages pages;
			auto reply = pgducklake::WorkerSessionRequest(session, request, lend_, &pages);
			lend_ = duckdb::MinValue<uint32_t>(lend_ * 2, pgducklake::MAX_LENT_PAGES);
			if (reply.empty()) {
				pgducklake::pg::ThrowProtocolError("malformed duckdb worker cursor reply");
			}
			if (reply[0] == ROWS_REPLY_ERROR) {
				Fail(pgducklake::DecodeErrorFrame(reply.data() + 1, reply.size() - 1));
				return;
			}
			size_t header = 1 + sizeof(id_) + (opens ? 1 : 0);
			if (reply.size() < header) {
				pgducklake::pg::ThrowProtocolError("malformed duckdb worker cursor reply");
			}
			memcpy(&id_, reply.data() + 1, sizeof(id_));
			if (opens) {
				statement_type_ = (duckdb::StatementType)reply[1 + sizeof(id_)];
				auto columns = pgducklake::DecodeSchemaFrame(reply.data() + header, reply.size() - header);
				types_ = std::move(columns.types);
				for (auto &name : columns.names) {
					names_.emplace_back(name);
				}
				opens = false;
			} else if (reply[0] == ROWS_REPLY_FAILED) {
				// The rows read before the failure come first.
				id_ = 0;
				late_error_ = pgducklake::DecodeErrorFrame(reply.data() + header, reply.size() - header);
			}
			for (auto &page : pages) {
				bool in_place;
				auto rows = reader_.Read(page->Data(), page->Size(), types_, in_place, page);
				if (!rows) {
					continue;
				}
				if (in_place && (!page->InPlace() || keeps_rows)) {
					// Such a page goes back before DuckDB runs on, and only an
					// overflow page within the session's quota keeps rows.
					auto copy = duckdb::make_uniq<duckdb::DataChunk>();
					copy->Initialize(duckdb::Allocator::DefaultAllocator(), types_);
					rows->Copy(*copy);
					rows = std::move(copy);
				}
				rows_.push_back(std::move(rows));
			}
			if (!reader_.Partial() || late_error_.HasError()) {
				return;
			}
			if (id_ == 0) {
				pgducklake::pg::ThrowProtocolError("the backend closed a cursor in the middle of a row");
			}
			request = FetchRequest();
		}
	}

	std::mutex mutex_;
	duckdb::weak_ptr<duckdb::ClientContext> session_;
	bool throw_errors_;
	uint64_t id_ = 0;
	// Pages the next request asks for.
	uint32_t lend_ = 1;
	duckdb::StatementType statement_type_ = duckdb::StatementType::SELECT_STATEMENT;
	duckdb::vector<duckdb::LogicalType> types_;
	duckdb::vector<duckdb::Identifier> names_;
	duckdb::ErrorData error_;
	// The backend's query failed after the rows that are still to be scanned.
	duckdb::ErrorData late_error_;
	pgducklake::PageReader reader_;
	// Rows read and not handed to a scan yet.
	std::deque<duckdb::unique_ptr<duckdb::DataChunk>> rows_;
};

/* Worker: a SELECT of the session's backend that can be scanned more than once, each time through its own cursor. */
struct BackendQuery {
	BackendQuery(duckdb::ClientContext &session_p, char kind_p, std::string sql_p)
	    : session(session_p.shared_from_this()), kind(kind_p), sql(std::move(sql_p)),
	      unread(duckdb::make_shared_ptr<BackendCursor>(session_p, kind, sql)), types(unread->Types()),
	      names(unread->Names()) {
	}

	duckdb::shared_ptr<BackendCursor>
	Open() {
		{
			std::lock_guard<std::mutex> lock(mutex);
			if (unread) {
				return std::move(unread);
			}
		}
		auto context = session.lock();
		if (!context) {
			pgducklake::pg::ThrowProtocolError("the duckdb worker session of a backend query is gone");
		}
		return duckdb::make_shared_ptr<BackendCursor>(*context, kind, sql);
	}

	duckdb::weak_ptr<duckdb::ClientContext> session;
	char kind;
	std::string sql;
	std::mutex mutex;
	// Opened to learn the columns; the first scan reads it.
	duckdb::shared_ptr<BackendCursor> unread;
	duckdb::vector<duckdb::LogicalType> types;
	duckdb::vector<duckdb::Identifier> names;
};

std::mutex backend_rows_mutex;
std::unordered_map<uint64_t, duckdb::shared_ptr<BackendQuery>> backend_rows;
uint64_t next_backend_rows_token = 0;

struct BackendRowsBindData : public duckdb::TableFunctionData {
	duckdb::shared_ptr<BackendQuery> query;
};

struct BackendRowsScanState : public duckdb::GlobalTableFunctionState {
	duckdb::shared_ptr<BackendCursor> cursor;
};

duckdb::unique_ptr<duckdb::FunctionData>
BackendRowsBind(duckdb::ClientContext &, duckdb::TableFunctionBindInput &input,
                duckdb::vector<duckdb::LogicalType> &return_types, duckdb::vector<duckdb::Identifier> &names) {
	auto token = input.inputs[0].GetValue<uint64_t>();
	std::lock_guard<std::mutex> lock(backend_rows_mutex);
	auto entry = backend_rows.find(token);
	if (entry == backend_rows.end()) {
		throw duckdb::InvalidInputException("pgducklake_backend_rows: unknown token");
	}
	auto bind_data = duckdb::make_uniq<BackendRowsBindData>();
	bind_data->query = entry->second;
	return_types = bind_data->query->types;
	names = bind_data->query->names;
	return std::move(bind_data);
}

duckdb::unique_ptr<duckdb::GlobalTableFunctionState>
BackendRowsInit(duckdb::ClientContext &, duckdb::TableFunctionInitInput &input) {
	auto state = duckdb::make_uniq<BackendRowsScanState>();
	state->cursor = input.bind_data->Cast<BackendRowsBindData>().query->Open();
	return std::move(state);
}

void
BackendRowsScan(duckdb::ClientContext &, duckdb::TableFunctionInput &input, duckdb::DataChunk &output) {
	input.global_state->Cast<BackendRowsScanState>().cursor->Scan(output);
}

/*
 * Worker: scan of a PostgreSQL relation. The dispatching backend runs the
 * scan's SELECT through a cursor, so the rows are those its user, snapshot and
 * transaction see.
 */
struct BackendTableScanState : public duckdb::GlobalTableFunctionState {
	duckdb::unique_ptr<BackendCursor> cursor;
	bool counts_only = false;
	duckdb::idx_t uncounted = 0;
};

std::string
QuotePostgresIdentifier(const std::string &name) {
	return duckdb::SQLQuotedIdentifier::ToString(name);
}

/* "<schema>\0<table>\0": how a request names a relation. */
std::string
RelationRequest(const std::string &schema, const std::string &table) {
	return schema + std::string(1, '\0') + table + std::string(1, '\0');
}

duckdb::unique_ptr<duckdb::FunctionData>
BackendTableBind(duckdb::ClientContext &context, duckdb::TableFunctionBindInput &input,
                 duckdb::vector<duckdb::LogicalType> &return_types, duckdb::vector<duckdb::Identifier> &names) {
	auto schema = input.inputs[0].GetValue<std::string>();
	auto table = input.inputs[1].GetValue<std::string>();

	// See DescribeTable for the reply's layout.
	auto reply = pgducklake::WorkerSessionRequest(context, WORKER_REQUEST_DESCRIBE + RelationRequest(schema, table));
	uint64_t cardinality;
	if (reply.size() < sizeof(cardinality)) {
		pgducklake::pg::ThrowProtocolError("malformed duckdb worker describe reply");
	}
	memcpy(&cardinality, reply.data(), sizeof(cardinality));
	auto byte_ordered_end = reply.find('\0', sizeof(cardinality));
	if (byte_ordered_end == std::string::npos) {
		pgducklake::pg::ThrowProtocolError("malformed duckdb worker describe reply");
	}
	auto frame = reply.data() + byte_ordered_end + 1;
	auto frame_size = reply.size() - byte_ordered_end - 1;
	if (pgducklake::DecodeFrameTag(frame, frame_size) == pgducklake::FrameTag::QUERY_ERROR) {
		pgducklake::DecodeErrorFrame(frame, frame_size).Throw();
	}
	auto columns = pgducklake::DecodeSchemaFrame(frame, frame_size);
	auto bind_data = duckdb::make_uniq<pgducklake::PostgresScanFunctionData>();
	bind_data->schema = schema;
	bind_data->table = table;
	bind_data->cardinality = cardinality;
	return_types = columns.types;
	for (auto &name : columns.names) {
		names.emplace_back(name);
		bind_data->column_names.push_back(QuotePostgresIdentifier(name));
	}
	if (byte_ordered_end - sizeof(cardinality) != columns.names.size()) {
		pgducklake::pg::ThrowProtocolError("malformed duckdb worker describe reply");
	}
	for (auto pos = sizeof(cardinality); pos < byte_ordered_end; pos++) {
		bind_data->byte_ordered_columns.push_back(reply[pos] == '1');
	}
	return std::move(bind_data);
}

duckdb::unique_ptr<duckdb::GlobalTableFunctionState>
BackendTableInit(duckdb::ClientContext &context, duckdb::TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<pgducklake::PostgresScanFunctionData>();
	duckdb::vector<duckdb::column_t> output_columns;
	auto relation = QuotePostgresIdentifier(bind_data.schema) + "." + QuotePostgresIdentifier(bind_data.table);
	auto query = pgducklake::PostgresScanQuery(input, relation, output_columns);

	auto state = duckdb::make_uniq<BackendTableScanState>();
	state->cursor = duckdb::make_uniq<BackendCursor>(context, WORKER_REQUEST_TABLE, query);
	state->counts_only = pgducklake::PostgresScanCountsOnly(input);
	if (state->counts_only) {
		duckdb::DataChunk count;
		count.Initialize(duckdb::Allocator::DefaultAllocator(), state->cursor->Types());
		state->cursor->Scan(count);
		state->uncounted = count.GetValue(0, 0).GetValue<uint64_t>();
	}
	return std::move(state);
}

void
BackendTableScan(duckdb::ClientContext &, duckdb::TableFunctionInput &input, duckdb::DataChunk &output) {
	auto &state = input.global_state->Cast<BackendTableScanState>();
	if (!state.counts_only) {
		state.cursor->Scan(output);
		return;
	}
	auto count = duckdb::MinValue<duckdb::idx_t>(state.uncounted, STANDARD_VECTOR_SIZE);
	output.SetChildCardinality(count);
	state.uncounted -= count;
}

/* The deparser names PostgreSQL relations pgduckdb.<schema>.<table>; the worker attaches no such catalog. */
duckdb::unique_ptr<duckdb::TableRef>
BackendTableReplacementScan(duckdb::ClientContext &context, duckdb::ReplacementScanInput &input,
                            duckdb::optional_ptr<duckdb::ReplacementScanData>) {
	if (input.catalog_name != "pgduckdb" || !pgducklake::HasWorkerSession(context)) {
		return nullptr;
	}
	duckdb::vector<duckdb::unique_ptr<duckdb::ParsedExpression>> arguments;
	arguments.push_back(duckdb::ConstantExpression::String(input.schema_name));
	arguments.push_back(duckdb::ConstantExpression::String(input.table_name));
	auto table = duckdb::make_uniq<duckdb::TableFunctionRef>();
	table->function =
	    duckdb::make_uniq<duckdb::FunctionExpression>(pgducklake::POSTGRES_SCAN_FUNCTION, std::move(arguments));
	return std::move(table);
}

/* pgducklake_metadata_table(name): a DuckLake metadata table, read by the session's backend. */
duckdb::unique_ptr<duckdb::FunctionData>
MetadataTableBind(duckdb::ClientContext &context, duckdb::TableFunctionBindInput &input,
                  duckdb::vector<duckdb::LogicalType> &return_types, duckdb::vector<duckdb::Identifier> &names) {
	auto bind_data = duckdb::make_uniq<BackendRowsBindData>();
	bind_data->query = duckdb::make_shared_ptr<BackendQuery>(
	    context, WORKER_REQUEST_TABLE,
	    "SELECT * FROM " + QuotePostgresIdentifier(PgDuckLakeMetadataManager::AttachedSchema()) + "." +
	        QuotePostgresIdentifier(input.inputs[0].GetValue<std::string>()));
	return_types = bind_data->query->types;
	names = bind_data->query->names;
	return std::move(bind_data);
}

void
RegisterBackendRowsFunctions(duckdb::ExtensionLoader &loader) {
	loader.RegisterFunction(duckdb::TableFunction("pgducklake_backend_rows", {duckdb::LogicalType::UBIGINT},
	                                              BackendRowsScan, BackendRowsBind, BackendRowsInit));
	loader.RegisterFunction(duckdb::TableFunction("pgducklake_metadata_table", {duckdb::LogicalType::VARCHAR},
	                                              BackendRowsScan, MetadataTableBind, BackendRowsInit));

	duckdb::TableFunction table(pgducklake::POSTGRES_SCAN_FUNCTION,
	                            {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR}, BackendTableScan,
	                            BackendTableBind, BackendTableInit);
	table.projection_pushdown = true;
	table.filter_pushdown = true;
	table.filter_prune = true;
	table.pushdown_expression = pgducklake::PostgresScanPushdownExpression;
	table.cardinality = pgducklake::PostgresScanCardinality;
	table.to_string = pgducklake::PostgresScanToString;
	loader.RegisterFunction(table);
}

/* Backend: the relation a request names (see RelationRequest), opened; `rest` receives what follows the name. */
struct RequestedRelation {
	RequestedRelation(const std::string &request, std::string &rest) {
		auto schema_end = request.find('\0');
		auto table_end = request.find('\0', schema_end + 1);
		std::string schema = request.substr(0, schema_end);
		std::string table = request.substr(schema_end + 1, table_end - schema_end - 1);
		rest = request.substr(table_end + 1);
		RangeVar *range_var = makeRangeVar(pstrdup(schema.c_str()), pstrdup(table.c_str()), -1);
		Oid relid = PostgresFunctionGuard(RangeVarGetRelidExtended, range_var, AccessShareLock, RVR_MISSING_OK, nullptr,
		                                  nullptr);
		if (!OidIsValid(relid)) {
			pgducklake::pg::ThrowWithSqlState(
			    duckdb::ExceptionType::CATALOG, "42P01",
			    duckdb::StringUtil::Format("relation \"%s.%s\" does not exist", schema, table));
		}
		rel = pgducklake::OpenRelation(relid);
	}
	~RequestedRelation() {
		pgducklake::CloseRelation(rel);
	}
	RequestedRelation(const RequestedRelation &) = delete;
	RequestedRelation &operator=(const RequestedRelation &) = delete;

	Relation rel;
};

/*
 * Backend: what the worker's scan binds to: the estimated row count, ByteOrderedColumns and a zero byte, then a SCHEMA
 * or QUERY_ERROR frame.
 */
std::string
DescribeTable(const std::string &request) {
	uint64_t cardinality = 0;
	std::string byte_ordered;
	std::string frame;
	try {
		std::string rest;
		RequestedRelation relation(request, rest);
		duckdb::CreateTableInfo info;
		pgducklake::SetTableInfo(info, relation.rel);
		cardinality = (uint64_t)pgducklake::EstimateRelSize(relation.rel);

		pgducklake::ResultSchema columns;
		for (auto &column : info.columns.Logical()) {
			columns.names.push_back(column.GetName().GetIdentifierName());
			columns.types.push_back(column.GetType());
		}
		byte_ordered = pgducklake::ByteOrderedColumns(relation.rel);
		frame = pgducklake::EncodeSchemaFrame(columns);
	} catch (const std::exception &ex) {
		byte_ordered.clear();
		frame = pgducklake::EncodeErrorFrame(duckdb::ErrorData(ex));
	}
	return std::string((const char *)&cardinality, sizeof(cardinality)) + byte_ordered + std::string(1, '\0') + frame;
}

/* Backend: answers PostgresScanIndexSupportsOrder; the keys follow the relation as "<attno> <order> <nulls>;". */
std::string
IndexSupportsOrder(const std::string &request) {
	try {
		std::string keys;
		RequestedRelation relation(request, keys);
		duckdb::vector<AttrNumber> order_attrs;
		duckdb::vector<pgducklake::PostgresOrderBySpec> orders;
		for (auto &key : duckdb::StringUtil::Split(keys, ';')) {
			auto fields = duckdb::StringUtil::Split(key, ' ');
			if (fields.size() != 3) {
				pgducklake::pg::ThrowProtocolError("malformed duckdb worker index order request");
			}
			pgducklake::PostgresOrderBySpec spec;
			spec.order_type = (duckdb::OrderType)std::stoi(fields[1]);
			spec.null_order = (duckdb::OrderByNullType)std::stoi(fields[2]);
			order_attrs.push_back((AttrNumber)std::stoi(fields[0]));
			orders.push_back(spec);
		}
		return pgducklake::PostgresIndexSupportsOrder(relation.rel, order_attrs, orders) ? "1" : "0";
	} catch (const std::exception &ex) {
		return pgducklake::EncodeErrorFrame(duckdb::ErrorData(ex));
	}
}

bool
IsIdentifierChar(char c) {
	return isalnum((unsigned char)c) || c == '_';
}

/* `sql` with the DuckLake named as `catalog` instead of PGDUCKLAKE_DUCKDB_CATALOG. */
std::string
RenameCatalog(const std::string &sql, const std::string &catalog) {
	const std::string name = PGDUCKLAKE_DUCKDB_CATALOG;
	std::string text;
	for (size_t i = 0; i < sql.size();) {
		bool match = sql.compare(i, name.size(), name) == 0 && (i == 0 || !IsIdentifierChar(sql[i - 1])) &&
		             (i + name.size() == sql.size() || !IsIdentifierChar(sql[i + name.size()]));
		text += match ? catalog : std::string(1, sql[i]);
		i += match ? name.size() : 1;
	}
	return text;
}

duckdb::table_function_bind_replace_t builtin_query_bind_replace;

duckdb::unique_ptr<duckdb::TableRef>
SessionQueryBindReplace(duckdb::ClientContext &context, duckdb::TableFunctionBindInput &input) {
	if (!input.inputs[0].IsNull()) {
		input.inputs[0] = duckdb::Value(RenameCatalog(input.inputs[0].ToString(), SessionCatalogName(context)));
	}
	return builtin_query_bind_replace(context, input);
}

void
ReplaceTableFunction(duckdb::ExtensionLoader &loader, duckdb::CreateTableFunctionInfo info) {
	info.internal = true;
	info.on_conflict = duckdb::OnCreateConflict::REPLACE_ON_CONFLICT;
	loader.RegisterFunction(std::move(info));
}

/* The text given to query() names the DuckLake like a backend does. */
void
OverrideQueryFunction(duckdb::ExtensionLoader &loader) {
	duckdb::TableFunction function = *loader.GetTableFunction(duckdb::Identifier("query")).functions.functions[0];
	builtin_query_bind_replace = function.bind_replace;
	function.bind_replace = SessionQueryBindReplace;
	ReplaceTableFunction(loader, duckdb::CreateTableFunctionInfo(function));
}

duckdb::table_function_bind_t enable_logging_bind;

/* A log file would be written by whichever backend's statement flushes the log. */
duckdb::unique_ptr<duckdb::FunctionData>
EnableLoggingBind(duckdb::ClientContext &context, duckdb::TableFunctionBindInput &input,
                  duckdb::vector<duckdb::LogicalType> &return_types, duckdb::vector<duckdb::Identifier> &names) {
	for (auto &param : input.named_parameters) {
		auto key = duckdb::StringUtil::Lower(param.first.c_str());
		if (key == "storage_path" || key == "storage_config" ||
		    (key == "storage" && duckdb::StringUtil::Lower(param.second.ToString()) == "file")) {
			throw duckdb::NotImplementedException(
			    "DuckDB cannot log to a file in the shared DuckDB worker: use storage => 'memory'");
		}
	}
	return enable_logging_bind(context, input, return_types, names);
}

duckdb::table_function_bind_t delete_orphaned_files_bind;

/* Everything below the data path that the catalog does not know is deleted: files of other databases too. */
duckdb::unique_ptr<duckdb::FunctionData>
DeleteOrphanedFilesBind(duckdb::ClientContext &context, duckdb::TableFunctionBindInput &input,
                        duckdb::vector<duckdb::LogicalType> &return_types, duckdb::vector<duckdb::Identifier> &names) {
	bool dry_run = false;
	for (auto &param : input.named_parameters) {
		if (duckdb::StringUtil::Lower(param.first.c_str()) == "dry_run" && !param.second.IsNull()) {
			dry_run = duckdb::BooleanValue::Get(param.second.DefaultCastAs(duckdb::LogicalType::BOOLEAN));
		}
	}
	if (!dry_run) {
		auto &catalog = duckdb::DuckLakeBaseMetadataFunction::GetCatalog(context, input);
		auto session = WorkerSessionContext(context);
		if (!session) {
			pgducklake::pg::ThrowProtocolError("orphaned files deleted outside a worker session");
		}
		auto databases = BackendQueryResult(*session, R"(
			SELECT oid::text, datname::text FROM pg_database
			WHERE datname <> current_database()
		)");
		if (databases->HasError()) {
			databases->ThrowError();
		}
		std::vector<std::pair<std::string, std::string>> other_databases;
		for (auto &row : *databases) {
			other_databases.emplace_back(row.GetValue<duckdb::string>(0), row.GetValue<duckdb::string>(1));
		}
		RequireExclusiveDataPath(catalog.DataPath(), other_databases);
	}
	return delete_orphaned_files_bind(context, input, return_types, names);
}

void
OverrideDeleteOrphanedFiles(duckdb::ExtensionLoader &loader) {
	duckdb::TableFunction function =
	    *loader.GetTableFunction(duckdb::Identifier("ducklake_delete_orphaned_files")).functions.functions[0];
	delete_orphaned_files_bind = function.bind;
	function.bind = DeleteOrphanedFilesBind;
	ReplaceTableFunction(loader, duckdb::CreateTableFunctionInfo(function));
}

void
OverrideEnableLogging(duckdb::ExtensionLoader &loader) {
	duckdb::TableFunctionSet functions {duckdb::Identifier("enable_logging")};
	for (auto &builtin : loader.GetTableFunction(duckdb::Identifier("enable_logging")).functions.functions) {
		duckdb::TableFunction function = *builtin;
		enable_logging_bind = function.bind;
		function.bind = EnableLoggingBind;
		functions.AddFunction(function);
	}
	ReplaceTableFunction(loader, duckdb::CreateTableFunctionInfo(functions));
}

} // namespace

bool
PostgresScanIndexSupportsOrder(duckdb::ClientContext &context, const PostgresScanFunctionData &bind_data,
                               const duckdb::vector<AttrNumber> &order_attrs,
                               const duckdb::vector<PostgresOrderBySpec> &orders) {
	std::string request = RelationRequest(bind_data.schema, bind_data.table);
	for (duckdb::idx_t i = 0; i < orders.size(); i++) {
		request += duckdb::StringUtil::Format("%d %d %d;", (int)order_attrs[i], (int)orders[i].order_type,
		                                      (int)orders[i].null_order);
	}
	// "1", "0" or a QUERY_ERROR frame.
	auto reply = WorkerSessionRequest(context, WORKER_REQUEST_INDEX_ORDER + request);
	if (reply != "1" && reply != "0") {
		DecodeErrorFrame(reply.data(), reply.size()).Throw();
	}
	return reply == "1";
}

namespace {

/* Worker: the attach serving one backend. */
struct BackendCatalog {
	int pid;
	std::string generation;
};

std::mutex backend_catalogs_mutex;
std::unordered_map<std::string, BackendCatalog> backend_catalogs;

/*
 * Worker: a connection that runs a backend's queries. It carries its id as a
 * session setting, and DuckLake copies a connection's extension settings to
 * the connections it opens on its behalf, so those name the connection whose
 * session their metadata requests go through.
 */
struct SessionConnection {
	duckdb::weak_ptr<duckdb::ClientContext> context;
	// The attach of the connection's backend.
	std::string catalog;
	// FILE_ACCESS_* of the role that dispatched the connection's current statement.
	uint32_t file_access = 0;
};

// Never destroyed: the engine's file system asks for a session's file access while the worker process exits.
std::mutex &session_connections_mutex = *new std::mutex;
std::unordered_map<uint64_t, SessionConnection> &session_connections =
    *new std::unordered_map<uint64_t, SessionConnection>;
uint64_t next_connection_id = 0;

/* The id `context` carries: its own if it runs a backend's queries, else the one of the connection it was opened for.
 */
uint64_t
ConnectionId(duckdb::ClientContext &context) {
	duckdb::Value id;
	if (!context.TryGetCurrentSetting(duckdb::Identifier(CONNECTION_ID_SETTING), id) || id.IsNull()) {
		return 0;
	}
	return id.GetValue<uint64_t>();
}

void
SetConnectionId(duckdb::ClientContext &context, uint64_t id) {
	duckdb::ExtensionOption option;
	duckdb::DBConfig::GetConfig(context).TryGetExtensionOption(duckdb::Identifier(CONNECTION_ID_SETTING), option);
	context.config.user_settings.SetUserSetting(option.setting_index.GetIndex(), duckdb::Value::UBIGINT(id));
}

/* Session thread: before the connection runs anything of the session. */
void
RegisterSessionConnection(duckdb::ClientContext &context, const std::string &catalog, uint32_t file_access) {
	uint64_t id = ConnectionId(context);
	std::lock_guard<std::mutex> lock(session_connections_mutex);
	if (id != 0) {
		session_connections[id].catalog = catalog;
		session_connections[id].file_access = file_access;
		return;
	}
	for (auto entry = session_connections.begin(); entry != session_connections.end();) {
		entry = entry->second.context.expired() ? session_connections.erase(entry) : std::next(entry);
	}
	id = ++next_connection_id;
	session_connections[id] = {context.shared_from_this(), catalog, file_access};
	SetConnectionId(context, id);
}

/* A backend tag is "<catalog>:<pid>:<generation>:<length of the metadata schema>:<metadata schema><attach
 * options>"; the backend changes the generation to ask for a fresh attach. */
struct BackendTag {
	std::string catalog;
	int pid;
	std::string generation;
	std::string metadata_schema;
	std::string attach_options;
};

BackendTag
ParseBackendTag(const std::string &tag) {
	auto catalog_end = tag.find(':');
	auto pid_end = tag.find(':', catalog_end + 1);
	auto generation_end = tag.find(':', pid_end + 1);
	auto length_end = tag.find(':', generation_end + 1);
	if (catalog_end == std::string::npos || pid_end == std::string::npos || generation_end == std::string::npos ||
	    length_end == std::string::npos) {
		pgducklake::pg::ThrowProtocolError("malformed duckdb worker backend tag");
	}
	// The schema name can hold any character, so its length delimits it.
	auto schema_length = std::stoul(tag.substr(generation_end + 1, length_end - generation_end - 1));
	if (length_end + 1 + schema_length > tag.size()) {
		pgducklake::pg::ThrowProtocolError("malformed duckdb worker backend tag");
	}
	return {tag.substr(0, catalog_end), std::stoi(tag.substr(catalog_end + 1, pid_end - catalog_end - 1)),
	        tag.substr(pid_end + 1, generation_end - pid_end - 1), tag.substr(length_end + 1, schema_length),
	        tag.substr(length_end + 1 + schema_length)};
}

/*
 * Session thread. The attach reads DuckLake metadata through the session's
 * backend, so the mutex is not held across it; a backend starts one query at
 * a time, so nothing else touches its entry meanwhile.
 */
void
EnsureBackendCatalog(duckdb::Connection &con, const BackendTag &tag) {
	{
		std::lock_guard<std::mutex> lock(backend_catalogs_mutex);
		auto &entry = backend_catalogs[tag.catalog];
		entry.pid = tag.pid;
		if (entry.generation == tag.generation) {
			return;
		}
		// Kept with its pid so a failed attach is still cleaned up.
		entry.generation.clear();
	}
	// Not on the session's connection: its transaction could roll the attach back.
	duckdb::Connection attach(*con.context->db);
	SetConnectionId(*attach.context, ConnectionId(*con.context));
	auto name = duckdb::SQLIdentifier::ToString(tag.catalog);
	DuckDBQueryOrThrow(*attach.context, "DETACH DATABASE IF EXISTS " + name);
	// Its own metadata catalog: no session touches another attach.
	PgDuckLakeMetadataManager::SetAttachedSchema(tag.metadata_schema);
	DuckDBQueryOrThrow(*attach.context, "ATTACH 'ducklake:" PGDUCKLAKE_DUCKDB_CATALOG ":' AS " + name +
	                                        " (METADATA_SCHEMA " + duckdb::SQLString::ToString(tag.metadata_schema) +
	                                        ", METADATA_CATALOG " + name + tag.attach_options + ")");
	std::lock_guard<std::mutex> lock(backend_catalogs_mutex);
	backend_catalogs[tag.catalog].generation = tag.generation;
}

/* Main thread, inside a transaction: drop the attaches of backends that exited. */
void
DetachDeadBackendCatalogs() {
	std::vector<std::string> dead;
	{
		std::lock_guard<std::mutex> lock(backend_catalogs_mutex);
		for (auto entry = backend_catalogs.begin(); entry != backend_catalogs.end();) {
			if (BackendPidGetProc(entry->second.pid) != NULL) {
				++entry;
				continue;
			}
			dead.push_back(entry->first);
			entry = backend_catalogs.erase(entry);
		}
	}
	if (dead.empty()) {
		return;
	}
	duckdb::Connection con(WorkerDatabase());
	for (auto &catalog : dead) {
		DuckDBQueryOrThrow(*con.context, "DETACH DATABASE IF EXISTS " + duckdb::SQLIdentifier::ToString(catalog));
	}
}

} // namespace

duckdb::shared_ptr<duckdb::ClientContext>
WorkerSessionContext(duckdb::ClientContext &context) {
	if (pgducklake::HasWorkerSession(context)) {
		return context.shared_from_this();
	}
	uint64_t id = ConnectionId(context);
	std::lock_guard<std::mutex> lock(session_connections_mutex);
	auto entry = session_connections.find(id);
	if (entry == session_connections.end()) {
		return nullptr;
	}
	auto session = entry->second.context.lock();
	return session && pgducklake::HasWorkerSession(*session) ? session : nullptr;
}

std::string
SessionCatalogName(duckdb::ClientContext &context) {
	uint64_t id = ConnectionId(context);
	std::lock_guard<std::mutex> lock(session_connections_mutex);
	auto entry = session_connections.find(id);
	return entry == session_connections.end() ? PGDUCKLAKE_DUCKDB_CATALOG : entry->second.catalog;
}

uint32_t
SessionFileAccess(duckdb::ClientContext &context) {
	uint64_t id = ConnectionId(context);
	if (id == WORKER_CONNECTION_ID) {
		return FILE_ACCESS_ALL;
	}
	std::lock_guard<std::mutex> lock(session_connections_mutex);
	auto entry = session_connections.find(id);
	return entry == session_connections.end() ? 0 : entry->second.file_access;
}

void
ConfigureSession(duckdb::Connection &con, const pgducklake::QueryFrame &frame) {
	auto tag = ParseBackendTag(frame.backend_tag);
	RegisterSessionConnection(*con.context, tag.catalog, frame.privileges);
	EnsureBackendCatalog(con, tag);
	// The connection outlives the statement; a table path it was given earlier must not.
	bool has_table_path = false;
	for (auto &setting : frame.settings) {
		has_table_path |= setting.first == "ducklake_default_table_path";
	}
	if (!has_table_path) {
		DuckDBQueryOrThrow(*con.context, "RESET SESSION ducklake_default_table_path");
	}
	for (auto &setting : frame.settings) {
		DuckDBQueryOrThrow(*con.context, "SET " + setting.first + " = " + setting.second.ToSQLString());
	}
}

namespace {

bool
IsSharedCatalogName(const std::string &name) {
	auto lower = duckdb::StringUtil::Lower(name);
	return lower == PGDUCKLAKE_DUCKDB_CATALOG || lower == "pgduckdb" || lower == "system" || lower == "temp" ||
	       (lower.size() == strlen(PGDUCKLAKE_DUCKDB_CATALOG) && duckdb::StringUtil::StartsWith(lower, "pgdl"));
}

/* Settable per session in DuckDB, but the engine only reads the global value
 * (a session value would do nothing) or setting one changes the whole process. */
const char *const ENGINE_READ_SETTINGS[] = {"allocator_background_threads",
                                            "allocator_flush_threshold",
                                            "debug_checkpoint_abort",
                                            "debug_checkpoint_scan_sleep_ms",
                                            "debug_checkpoint_sleep_ms",
                                            "debug_force_commit_failure",
                                            "debug_force_commit_revert_failure",
                                            "debug_force_flush_append_failure",
                                            "debug_skip_checkpoint_on_commit",
                                            "debug_verify_blocks",
                                            "initial_column_segment_size",
                                            "vacuum_rebuild_indexes",
                                            "wal_autocheckpoint_entries"};

/* The worker's own SETs, which a locked configuration must still allow. */
const char *const WORKER_OWN_SETTINGS[] = {"TimeZone", "ducklake_default_table_path", "azure_transport_option_type",
                                           CONNECTION_ID_SETTING};

/* Own settings a user may not change once the configuration is locked. Written while the worker starts. */
duckdb::identifier_set_t locked_own_settings;

bool
IsEngineWideSetting(const duckdb::ConfigurationOption &option) {
	if (option.default_value ? option.scope == duckdb::SettingScopeTarget::GLOBAL_ONLY : option.set_local == nullptr) {
		return true;
	}
	for (auto name : ENGINE_READ_SETTINGS) {
		if (duckdb::StringUtil::CIEquals(option.name, name)) {
			return true;
		}
	}
	return false;
}

bool
SettingHasSessionScope(duckdb::ClientContext &context, const duckdb::Identifier &name) {
	auto option = duckdb::DBConfig::GetOptionByName(name);
	if (option) {
		return !IsEngineWideSetting(*option);
	}
	duckdb::ExtensionOption extension_option;
	if (duckdb::DBConfig::GetConfig(context).TryGetExtensionOption(name, extension_option)) {
		return extension_option.supports_session;
	}
	// Unknown here: DuckDB resolves it (or fails) at the session scope forced below.
	return true;
}

/* "name = value; ..." with values in DuckDB syntax; a ';' inside quotes does not separate. */
std::vector<std::pair<std::string, std::string>>
ParseWorkerDuckdbSettings(const std::string &text) {
	std::vector<std::string> items(1);
	char quote = 0;
	for (char c : text) {
		if (quote) {
			quote = c == quote ? 0 : quote;
		} else if (c == '\'' || c == '"') {
			quote = c;
		} else if (c == ';') {
			items.emplace_back();
			continue;
		}
		items.back() += c;
	}
	if (quote) {
		throw duckdb::InvalidInputException("unterminated quote");
	}
	std::vector<std::pair<std::string, std::string>> settings;
	for (auto &item : items) {
		duckdb::StringUtil::Trim(item);
		if (item.empty()) {
			continue;
		}
		auto equals = item.find('=');
		auto name = item.substr(0, equals);
		auto value = equals == std::string::npos ? "" : item.substr(equals + 1);
		duckdb::StringUtil::Trim(name);
		duckdb::StringUtil::Trim(value);
		bool is_name = !name.empty() && !isdigit((unsigned char)name[0]);
		for (char c : name) {
			is_name &= isalnum((unsigned char)c) || c == '_';
		}
		if (!is_name || value.empty()) {
			throw duckdb::InvalidInputException("expected \"name = value\" but found \"%s\"", item);
		}
		settings.emplace_back(name, value);
	}
	return settings;
}

[[noreturn]] void
ThrowSessionSetting(const std::string &name) {
	throw duckdb::InvalidInputException(
	    "DuckDB setting \"%s\" is a session setting: each backend sets it with ducklake.raw_query('SET %s = ...')",
	    name, name);
}

/* What a backend can tell without an engine: syntax, and the scope of DuckDB's built-in settings. */
void
CheckWorkerDuckdbSettingName(const std::string &name) {
	auto option = duckdb::DBConfig::GetOptionByName(duckdb::Identifier(name));
	if (option) {
		if (!IsEngineWideSetting(*option)) {
			ThrowSessionSetting(name);
		}
		return;
	}
	// A setting of an extension the worker may load: checked when it starts.
	if (duckdb::ExtensionHelper::FindExtensionInEntries(duckdb::Identifier(name), duckdb::EXTENSION_SETTINGS).empty()) {
		throw duckdb::InvalidInputException("unknown DuckDB setting \"%s\"", name);
	}
}

/* Worker start: SET GLOBAL every entry of ducklake.worker_duckdb_settings; any failure keeps the worker from
 * starting. lock_configuration goes last and leaves the worker's own SETs allowed. */
void
ApplyWorkerDuckdbSettings(duckdb::Connection &con) {
	// New scheduler threads inherit this thread's signal mask.
	pgducklake::ThreadSignalBlockGuard guard;
	auto &config = duckdb::DBConfig::GetConfig(*con.context);
	std::string lock;
	std::string name;
	try {
		for (auto &setting : ParseWorkerDuckdbSettings(worker_duckdb_settings)) {
			name = setting.first;
			CheckWorkerDuckdbSettingName(name);
			auto sql = "SET GLOBAL " + name + " = " + setting.second;
			duckdb::Parser parser(*con.context);
			parser.ParseQuery(sql);
			if (parser.statements.size() != 1 || parser.statements[0]->type != duckdb::StatementType::SET_STATEMENT) {
				throw duckdb::InvalidInputException("not a value: %s", setting.second);
			}
			duckdb::ExtensionOption extension_option;
			if (config.TryGetExtensionOption(duckdb::Identifier(name), extension_option) &&
			    extension_option.supports_session) {
				ThrowSessionSetting(name);
			}
			if (duckdb::StringUtil::CIEquals(name, "lock_configuration")) {
				lock = sql;
				continue;
			}
			DuckDBQueryOrThrow(*con.context, sql);
		}
		if (lock.empty()) {
			return;
		}
		name = "lock_configuration";
		auto user_allowed = config.GetAllowedConfigs();
		DuckDBQueryOrThrow(*con.context, lock);
		if (!duckdb::Settings::Get<duckdb::LockConfigurationSetting>(config)) {
			return;
		}
		for (auto own : WORKER_OWN_SETTINGS) {
			if (!user_allowed.count(duckdb::Identifier(own))) {
				locked_own_settings.insert(duckdb::Identifier(own));
				config.AddAllowedConfig(duckdb::Identifier(own));
			}
		}
	} catch (std::exception &ex) {
		pgducklake::pg::ThrowWithSqlState(
		    duckdb::ExceptionType::INVALID_INPUT, "F0000",
		    duckdb::StringUtil::Format("ducklake.worker_duckdb_settings: cannot set \"%s\": %s", name,
		                               duckdb::ErrorData(ex).RawMessage()));
	}
}

} // namespace

std::string
CheckWorkerDuckdbSettings(const char *value) {
	try {
		for (auto &setting : ParseWorkerDuckdbSettings(value)) {
			CheckWorkerDuckdbSettingName(setting.first);
		}
	} catch (std::exception &ex) {
		return duckdb::ErrorData(ex).RawMessage();
	}
	return "";
}

/*
 * The engine is shared, so a statement a user wrote may only change the state
 * of its backend's connection: SET and RESET are forced to the session scope
 * and refused for engine-wide settings (ducklake.worker_duckdb_settings sets
 * those), and the catalogs backends rely on cannot be attached or detached.
 * Whoever wrote the statement, a database file is attached only for a role
 * that may read and write server files (see file_access.hpp).
 */
void
VetStatement(duckdb::Connection &con, const pgducklake::QueryFrame &frame, duckdb::SQLStatement &statement) {
	if (statement.type == duckdb::StatementType::PREPARE_STATEMENT) {
		VetStatement(con, frame, *statement.Cast<duckdb::PrepareStatement>().statement);
		return;
	}
	if (statement.type == duckdb::StatementType::ATTACH_STATEMENT) {
		auto &info = *statement.Cast<duckdb::AttachStatement>().info;
		bool constant =
		    !info.parsed_path || info.parsed_path->GetExpressionClass() == duckdb::ExpressionClass::CONSTANT;
		AuthorizeAttach(frame.privileges, constant,
		                info.parsed_path && constant
		                    ? info.parsed_path->Cast<duckdb::ConstantExpression>().GetLiteral().ToValue().ToString()
		                    : info.path);
	}
	if (!frame.user_sql) {
		return;
	}
	switch (statement.type) {
	case duckdb::StatementType::SET_STATEMENT: {
		auto &set = statement.Cast<duckdb::SetStatement>();
		if (set.scope == duckdb::SetScope::VARIABLE) {
			return;
		}
		if (duckdb::StringUtil::CIEquals(set.name.GetIdentifierName(), CONNECTION_ID_SETTING)) {
			throw duckdb::InvalidInputException("DuckDB setting \"%s\" belongs to the shared DuckDB worker",
			                                    CONNECTION_ID_SETTING);
		}
		if (!SettingHasSessionScope(*con.context, set.name)) {
			throw duckdb::NotImplementedException(
			    "DuckDB setting \"%s\" is engine-wide: the shared DuckDB worker serves every backend, so a "
			    "backend cannot change it. Set it for the whole database with ALTER DATABASE ... SET "
			    "ducklake.worker_duckdb_settings = '%s = ...' and terminate the worker",
			    set.name.GetIdentifierName(), set.name.GetIdentifierName());
		}
		if (locked_own_settings.count(set.name)) {
			throw duckdb::InvalidInputException(
			    "Cannot change configuration option %s - the configuration has been locked", set.name);
		}
		set.scope = duckdb::SetScope::SESSION;
		return;
	}
	/* TODO: user attaches are engine-wide: DatabaseManager has no per-connection hook, so scoping them
	 * needs per-backend aliases as for the DuckLake attach. */
	case duckdb::StatementType::ATTACH_STATEMENT:
	case duckdb::StatementType::DETACH_STATEMENT: {
		bool attaches = statement.type == duckdb::StatementType::ATTACH_STATEMENT;
		auto &name = attaches ? statement.Cast<duckdb::AttachStatement>().info->name
		                      : statement.Cast<duckdb::DetachStatement>().info->name;
		if (IsSharedCatalogName(name.GetIdentifierName())) {
			throw duckdb::NotImplementedException("cannot %s database \"%s\": the shared DuckDB worker manages it",
			                                      attaches ? "attach" : "detach", name.GetIdentifierName());
		}
		return;
	}
	case duckdb::StatementType::PRAGMA_STATEMENT: {
		auto name = duckdb::StringUtil::Lower(statement.Cast<duckdb::PragmaStatement>().info->name.GetIdentifierName());
		if (name == "force_checkpoint" || name == "enable_checkpoint_on_shutdown" ||
		    name == "disable_checkpoint_on_shutdown") {
			throw duckdb::NotImplementedException(
			    "PRAGMA %s changes the shared DuckDB worker for every backend, so a backend cannot run it", name);
		}
		return;
	}
	case duckdb::StatementType::LOAD_STATEMENT:
		// INSTALL and LOAD read and write server files outside the file system DuckDB queries use.
		RequireSessionFileAccess(frame.privileges, FILE_ACCESS_ALL);
		return;
	default:
		return;
	}
}

/* Messages name the DuckLake as backends do; both names have the same length, so error carets stay put. */
void
RewriteText(const pgducklake::QueryFrame &frame, std::string &message) {
	const std::string catalog = ParseBackendTag(frame.backend_tag).catalog;
	const std::string name = PGDUCKLAKE_DUCKDB_CATALOG;
	message = duckdb::StringUtil::Replace(message, catalog, name);
	// A query excerpt may start or end inside the name.
	for (size_t cut = 1; cut < name.size(); cut++) {
		message =
		    duckdb::StringUtil::Replace(message, "..." + catalog.substr(cut) + ".", "..." + name.substr(cut) + ".");
		message = duckdb::StringUtil::Replace(message, catalog.substr(0, cut) + "...", name.substr(0, cut) + "...");
	}
}

duckdb::unique_ptr<duckdb::QueryResult>
BackendQueryResult(duckdb::ClientContext &session, const std::string &sql, bool table_read) {
	BackendCursor cursor(session, table_read ? WORKER_REQUEST_TABLE : WORKER_REQUEST_QUERY, sql, false);
	if (cursor.Failed()) {
		return duckdb::make_uniq<duckdb::QueryResult>(cursor.Error());
	}
	auto &allocator = duckdb::Allocator::DefaultAllocator();
	auto collection = duckdb::make_uniq<duckdb::ColumnDataCollection>(allocator, cursor.Types());
	duckdb::DataChunk chunk;
	chunk.Initialize(allocator, cursor.Types());
	for (;;) {
		chunk.Reset();
		cursor.Scan(chunk);
		if (cursor.Failed()) {
			return duckdb::make_uniq<duckdb::QueryResult>(cursor.Error());
		}
		if (chunk.size() == 0) {
			break;
		}
		collection->Append(chunk);
	}
	return duckdb::make_uniq<duckdb::QueryResult>(cursor.StatementType(), duckdb::StatementProperties(), cursor.Names(),
	                                              std::move(collection), duckdb::ClientProperties());
}

BackendRows::BackendRows(duckdb::ClientContext &session, const std::string &sql) {
	auto query = duckdb::make_shared_ptr<BackendQuery>(session, WORKER_REQUEST_ROWS, sql);
	std::lock_guard<std::mutex> lock(backend_rows_mutex);
	token_ = ++next_backend_rows_token;
	backend_rows.emplace(token_, std::move(query));
}

BackendRows::~BackendRows() {
	std::lock_guard<std::mutex> lock(backend_rows_mutex);
	backend_rows.erase(token_);
}

std::string
BackendRows::TableExpression() const {
	return "pgducklake_backend_rows(" + std::to_string(token_) + ")";
}

/* The kernel lets a process raise its score, and lower it as far as a privileged process lowered it for an
 * ancestor (the postmaster started with a negative score), not further. */
static void
ApplyOomScoreAdj() {
	if (worker_oom_score_adj[0] == '\0') {
		return;
	}
#ifdef __linux__
	int fd = open("/proc/self/oom_score_adj", O_WRONLY);
	ssize_t length = (ssize_t)strlen(worker_oom_score_adj);
	bool written = fd >= 0 && write(fd, worker_oom_score_adj, length) == length;
	int write_errno = errno;
	if (fd >= 0) {
		close(fd);
	}
	if (!written) {
		errno = write_errno;
		ereport(LOG, (errmsg("pg_ducklake duckdb worker: could not set oom_score_adj to %s: %m", worker_oom_score_adj),
		              errhint("Without privileges a process lowers its score only as far as a privileged process "
		                      "lowered it for the postmaster.")));
	}
#else
	ereport(LOG, (errmsg("pg_ducklake duckdb worker: \"ducklake.worker_oom_score_adj\" has no effect on this "
	                     "platform")));
#endif
}

static void
LogEngineLimits(duckdb::Connection &con) {
	auto result = DuckDBQueryOrThrow(*con.context, R"(
		SELECT current_setting('memory_limit'), current_setting('temp_directory'),
		       current_setting('max_temp_directory_size'), current_setting('threads')::VARCHAR
	)");
	auto chunk = result->Fetch();
	auto value = [&](duckdb::idx_t column) {
		return chunk->GetValue(column, 0).ToString();
	};
	std::string oom_score_adj;
#ifdef __linux__
	std::ifstream file("/proc/self/oom_score_adj");
	if (std::getline(file, oom_score_adj)) {
		oom_score_adj = ", oom_score_adj " + oom_score_adj;
	}
#endif
	ereport(LOG,
	        (errmsg("pg_ducklake duckdb worker: memory limit %s, temporary directory \"%s\" (limit %s), %s threads%s",
	                value(0).c_str(), value(1).c_str(), value(2).c_str(), value(3).c_str(), oom_score_adj.c_str())));
}

void
RegisterWorkerFunctions(duckdb::ExtensionLoader &loader) {
	RegisterBackendRowsFunctions(loader);
	auto &config = duckdb::DBConfig::GetConfig(loader.GetDatabaseInstance());
	config.AddExtensionOption(duckdb::Identifier(CONNECTION_ID_SETTING), "Connection that runs the backend's queries",
	                          duckdb::LogicalType::UBIGINT);
	config.replacement_scans.emplace_back(BackendTableReplacementScan);
	duckdb::OptimizerExtension::Register(config, PostgresOrderPushdownOptimizer());
	OverrideQueryFunction(loader);
	OverrideEnableLogging(loader);
	OverrideDeleteOrphanedFiles(loader);
}

duckdb::DuckDB &
PrimeWorkerEngine() {
	auto &database = WorkerDatabase();
	// Each WorkerConnection() applies what changed since the last one; the first loads the secrets.
	WorkerConnection();
	SetConnectionId(*WorkerConnection().context, WORKER_CONNECTION_ID);
	ApplyWorkerDuckdbSettings(WorkerConnection());
	ApplyOomScoreAdj();
	LogEngineLimits(WorkerConnection());
	WorkerEngineStarted(*database.instance);
	return database;
}

static void
RefreshWorkerConnection() {
	WorkerConnection();
	// The worker may have started before its database had a DuckLake.
	if (!duckdb::DatabaseManager::Get(*WorkerDatabase().instance).GetDatabase(PGDUCKLAKE_DUCKDB_CATALOG) &&
	    PgDuckLakeMetadataManager::IsInitialized()) {
		AttachWorkerDuckLake();
	}
	DetachDeadBackendCatalogs();
}

/* Re-applies SERVER / USER MAPPING changes (the syscache callbacks mark the
 * secrets stale) to the shared engine before a session starts. Failures only warn.
 * TODO: scope secrets per backend with a SecretStorage (SecretManager::LoadSecretStorage) that
 * resolves the caller's user mapping from the transaction's ClientContext, or DuckDB's "connection" storage. */
void
BeforeWorkerSession() {
	StartTransactionCommand();
	PushActiveSnapshot(GetTransactionSnapshot());
	AcceptInvalidationMessages();
	SyncAllowedDirectories();

	volatile bool ok = false;
	PG_TRY();
	{
		InvokeCPPFunc(RefreshWorkerConnection);
		ok = true;
	}
	PG_CATCH();
	{
		MemoryContext saved = MemoryContextSwitchTo(TopMemoryContext);
		ErrorData *edata = CopyErrorData();
		FlushErrorState();
		MemoryContextSwitchTo(saved);
		elog(WARNING, "pg_ducklake duckdb worker: failed to refresh connection state: %s",
		     edata->message ? edata->message : "unknown");
		FreeErrorData(edata);
	}
	PG_END_TRY();

	if (ok) {
		PopActiveSnapshot();
		CommitTransactionCommand();
	} else {
		AbortCurrentTransaction();
	}
}

/* The attach may have cached metadata this transaction wrote; it is replaced when such a transaction aborts. */
static bool dispatched_after_write = false;

/* The worker waits for this backend's reply; a statement dispatched now would wait for the worker. */
static bool serving_request = false;

bool
ServingWorkerRequest() {
	return serving_request;
}

/* Dispatches that were dropped while they had cursors; PostgreSQL could not be called then. */
static std::vector<uint64_t> dropped_dispatches;

static void
CloseDroppedCursors() {
	while (!dropped_dispatches.empty()) {
		uint64_t dispatch = dropped_dispatches.back();
		dropped_dispatches.pop_back();
		CloseCursorsLocally(dispatch);
	}
}

void
DispatchEnded(uint64_t dispatch, bool in_statement) {
	ForgetQueryRowsLocally(dispatch);
	if (in_statement) {
		CloseCursorsLocally(dispatch);
	} else if (HasCursorsLocally(dispatch)) {
		dropped_dispatches.push_back(dispatch);
	}
}

/* Backend: the control reply for rows written into the worker's pages (see ROWS_REPLY_ERROR). */
static std::string
EncodeRowsReply(const RowsReply &rows, bool opens) {
	if (rows.error.HasError() && (rows.pages_used == 0 || opens)) {
		return ROWS_REPLY_ERROR + pgducklake::EncodeErrorFrame(rows.error);
	}
	std::string reply(1, rows.error.HasError() ? ROWS_REPLY_FAILED : ROWS_REPLY_ROWS);
	reply.append((const char *)&rows.cursor, sizeof(rows.cursor));
	if (rows.error.HasError()) {
		return reply + pgducklake::EncodeErrorFrame(rows.error);
	}
	if (opens) {
		reply += (char)rows.statement_type;
		pgducklake::ResultSchema columns;
		columns.types = rows.types;
		columns.names = rows.names;
		reply += pgducklake::EncodeSchemaFrame(columns);
	}
	return reply;
}

/* Backend, inside the dispatching statement: run the worker's metadata SQL and cursors over SPI. Rows go
 * into `pages`; the reply says what happened and `pages_used` how many were written. */
std::string
ServeRequest(uint64_t dispatch, const std::string &request, const std::vector<char *> &pages, size_t page_size,
             uint32_t &pages_used) {
	if (request.empty()) {
		pgducklake::pg::ThrowProtocolError("empty duckdb worker request");
	}
	CloseDroppedCursors();
	duckdb::string sql = request.substr(1);
	std::string reply;
	serving_request = true;
	struct Served {
		~Served() {
			serving_request = false;
		}
	} served;
	RowsReply rows;
	rows.pages = &pages;
	rows.page_size = page_size;
	auto require_page = [&] {
		if (pages.empty()) {
			pgducklake::pg::ThrowProtocolError("duckdb worker request for rows without a page");
		}
	};
	// An error reply tells the worker to ignore what the pages hold.
	auto rows_reply = [&](bool opens) {
		std::string encoded = EncodeRowsReply(rows, opens);
		pages_used = encoded[0] == ROWS_REPLY_ERROR ? 0 : rows.pages_used;
		return encoded;
	};
	switch (request[0]) {
	case WORKER_REQUEST_QUERY:
		require_page();
		OpenQueryLocally(rows, sql, dispatch);
		reply = rows_reply(true);
		break;
	case WORKER_REQUEST_TABLE:
		require_page();
		OpenCursorLocally(rows, sql, true, dispatch);
		return rows_reply(true);
	case WORKER_REQUEST_ROWS:
		require_page();
		OpenCursorLocally(rows, sql, false, dispatch);
		reply = rows_reply(true);
		break;
	case WORKER_REQUEST_FETCH: {
		require_page();
		if (sql.size() != sizeof(rows.cursor)) {
			pgducklake::pg::ThrowProtocolError("malformed duckdb worker fetch request");
		}
		memcpy(&rows.cursor, sql.data(), sizeof(rows.cursor));
		FetchRowsLocally(rows, dispatch);
		return rows_reply(false);
	}
	case WORKER_REQUEST_DESCRIBE:
		return DescribeTable(sql);
	case WORKER_REQUEST_INDEX_ORDER:
		return IndexSupportsOrder(sql);
	case WORKER_REQUEST_COMMIT: {
		// Empty, or a QUERY_ERROR frame.
		try {
			auto result = ExecuteMetadataCommitLocally(sql);
			if (result->HasError()) {
				reply = pgducklake::EncodeErrorFrame(result->GetErrorObject());
			}
		} catch (const std::exception &ex) {
			reply = pgducklake::EncodeErrorFrame(duckdb::ErrorData(ex));
		}
		break;
	}
	default:
		pgducklake::pg::ThrowProtocolError(
		    duckdb::StringUtil::Format("unknown duckdb worker request kind %d", (int)request[0]));
	}
	if (TransactionIdIsValid(GetTopTransactionIdIfAny())) {
		dispatched_after_write = true;
	}
	return reply;
}

/* The worker holds a DuckDB transaction that ends with this backend's transaction. */
static bool worker_transaction_open = false;

bool
WorkerTransactionOpen() {
	return worker_transaction_open;
}

/*
 * Gate flipped on only around DuckLake's metadata-commit
 * BeginInternalSubTransaction (its retry loop catches unique-violations); any
 * other SAVEPOINT while the worker holds this transaction's writes is rejected below.
 */
bool allow_subtransaction = false;

/* The transaction's connection in the worker is busy with the statement this backend is answering. */
static void
CheckWorkerTransactionFree() {
	if (serving_request && worker_transaction_open) {
		throw duckdb::NotImplementedException(
		    "a query that the shared DuckDB worker runs in this backend cannot use DuckLake in a transaction "
		    "that already wrote DuckLake tables");
	}
}

/* Every DuckDB statement runs in the worker; one it cannot run fails here. */
static void
CheckDispatchable(const Query *query) {
	if (query->hasModifyingCTE) {
		throw duckdb::NotImplementedException(
		    "a query on DuckLake tables cannot have a data-modifying statement in WITH");
	}
	if (IsInParallelMode()) {
		throw duckdb::NotImplementedException("a query on DuckLake tables cannot run in parallel mode");
	}
	if (RecoveryInProgress()) {
		throw duckdb::NotImplementedException(
		    "DuckLake tables cannot be queried during recovery: the shared DuckDB worker starts once recovery ends");
	}
}

/* This backend's attach in the worker. Same length as PGDUCKLAKE_DUCKDB_CATALOG (see RewriteText). */
static const char *
BackendCatalogName() {
	static char name[sizeof(PGDUCKLAKE_DUCKDB_CATALOG)];
	if (name[0] == '\0') {
		static const char digits[] = "0123456789abcdefghijklmnopqrstuvwxyz";
		size_t length = sizeof(name) - 1;
		memcpy(name, "pgdl", 4);
		uint32 pid = (uint32)MyProcPid;
		for (size_t i = length; i > 4; i--) {
			name[i - 1] = digits[pid % 36];
			pid /= 36;
		}
		name[length] = '\0';
	}
	return name;
}

static uint64 backend_catalog_generation = 0;
static bool worker_catalog_stale = false;

static uint32 worker_connection_epoch = 0;

void
ResetWorkerSession() {
	worker_connection_epoch++;
	worker_catalog_stale = true;
}

/* The extension may have been dropped; an open worker transaction keeps its attach until it ends. */
static bool worker_catalog_dropped = false;

/* The options generation this backend's attach has loaded. */
static uint64_t attach_options_generation = 0;
/* This transaction wrote the ducklake_metadata table; `directly`: not through this backend's attach. */
static bool options_written = false;
static bool options_written_directly = false;

void
InvalidateWorkerCatalog() {
	worker_catalog_dropped = true;
}

static std::string backend_attach_options;

/* Kept for the frames sent where the catalogs cannot be read. */
static std::string backend_metadata_schema = PGDUCKLAKE_PG_SCHEMA;

/* The role's file access with the last statement; its transaction ends with it. */
static uint32_t transaction_file_access = 0;

/* `ends_transaction`: a COMMIT or ROLLBACK, sent where the catalogs cannot be read. */
static pgducklake::QueryFrame
WorkerFrame(std::string sql, bool check_table_path = false, bool ends_transaction = false,
            const char *table_path = default_table_path) {
	if (!ends_transaction) {
		std::string metadata_schema = MetadataSchemaName();
		if (metadata_schema != backend_metadata_schema) {
			// The extension was created again with another schema, possibly by another session.
			backend_metadata_schema = std::move(metadata_schema);
			worker_catalog_dropped = true;
		}
	}
	if (!worker_transaction_open && !ends_transaction) {
		// Resolves the schema, so that its invalidation is recognized from here on.
		DucklakeNamespaceOid();
		uint64_t options_generation = OptionsGeneration();
		if (worker_catalog_dropped || options_generation != attach_options_generation) {
			worker_catalog_dropped = false;
			attach_options_generation = options_generation;
			worker_catalog_stale = true;
		}
	}
	if (worker_catalog_stale) {
		worker_catalog_stale = false;
		backend_catalog_generation++;
	}
	pgducklake::QueryFrame frame;
	frame.sql = std::move(sql);
	frame.backend_tag = duckdb::StringUtil::Format(
	    "%s:%d:%lld.%llu:%llu:%s%s", BackendCatalogName(), (int)MyProcPid, (long long)MyStartTimestamp,
	    (unsigned long long)backend_catalog_generation, (unsigned long long)backend_metadata_schema.size(),
	    backend_metadata_schema, backend_attach_options);
	frame.in_transaction = worker_transaction_open;
	frame.connection_epoch = worker_connection_epoch;
	frame.settings.emplace_back("TimeZone", duckdb::Value(GetConfigOption("TimeZone", false, true)));
	if (!ends_transaction) {
		transaction_file_access = RoleFileAccess();
		auto permitted_path = PermittedTablePath(table_path, check_table_path);
		if (!permitted_path.empty()) {
			frame.settings.emplace_back("ducklake_default_table_path", duckdb::Value(permitted_path));
		}
	}
	frame.privileges = transaction_file_access;
	return frame;
}

duckdb::unique_ptr<duckdb::QueryResult>
QueryInWorker(const std::string &sql, bool user_sql, bool force_transaction, const char *table_path) {
	CheckWorkerTransactionFree();
	std::string text = RenameCatalog(sql, BackendCatalogName());
	if (!worker_transaction_open && IsSubTransaction()) {
		throw duckdb::NotImplementedException("SAVEPOINT and subtransactions are not supported in DuckDB");
	}
	bool begins = !worker_transaction_open && (force_transaction || IsInTransactionBlock(true));
	worker_transaction_open |= begins;
	pgducklake::QueryFrame frame =
	    WorkerFrame(std::move(text), user_sql, false, table_path ? table_path : default_table_path);
	frame.begins_transaction = begins;
	frame.user_sql = user_sql;

	auto remote = DispatchQuery(std::move(frame));
	auto &schema = remote->Schema();
	duckdb::vector<duckdb::Identifier> names;
	for (auto &column : schema.names) {
		names.emplace_back(column);
	}
	// The schema of a statement the worker binds only when it runs has no usable types.
	duckdb::unique_ptr<duckdb::ColumnDataCollection> collection;
	while (auto chunk = remote->Fetch()) {
		if (!collection) {
			collection = duckdb::make_uniq<duckdb::ColumnDataCollection>(duckdb::Allocator::DefaultAllocator(),
			                                                             chunk->GetTypes());
		}
		collection->Append(*chunk);
	}
	if (!collection) {
		collection =
		    duckdb::make_uniq<duckdb::ColumnDataCollection>(duckdb::Allocator::DefaultAllocator(), schema.types);
	}
	return duckdb::make_uniq<duckdb::QueryResult>(duckdb::StatementType::SELECT_STATEMENT,
	                                              duckdb::StatementProperties(), std::move(names),
	                                              std::move(collection), duckdb::ClientProperties());
}

void
ReattachWorkerCatalog(const std::string &attach_options) {
	worker_catalog_stale = true;
	// The attach is undone with the transaction that made it.
	dispatched_after_write = true;
	backend_attach_options = attach_options;
	try {
		QueryInWorker("SELECT 1");
	} catch (...) {
		backend_attach_options.clear();
		worker_catalog_stale = true;
		throw;
	}
	backend_attach_options.clear();
}

/* The worker commits; DuckLake's metadata writes come back and join this transaction. */
void
CommitWorkerTransaction() {
	auto result = DispatchQuery(WorkerFrame("COMMIT", false, true));
	worker_transaction_open = false;
	result->Schema();
	while (result->Fetch()) {
	}
}

void
RollbackWorkerTransaction() {
	auto result = DispatchQuery(WorkerFrame("ROLLBACK", false, true));
	worker_transaction_open = false;
	result->Schema();
	while (result->Fetch()) {
	}
}

/* The backend's one transaction callback; the order of its parts is the order they ran in as separate callbacks. */
static void
WorkerXactCallback(XactEvent event, void *) {
	// An error that skips the restore of the gate ends in an abort.
	if (event == XACT_EVENT_ABORT || event == XACT_EVENT_PARALLEL_ABORT) {
		allow_subtransaction = false;
	}
	if (event == XACT_EVENT_PRE_COMMIT && worker_transaction_open) {
		InvokeCPPFunc(CommitWorkerTransaction);
	}
	if (event == XACT_EVENT_ABORT && dispatched_after_write) {
		backend_catalog_generation++;
	}
	if (event == XACT_EVENT_COMMIT && options_written) {
		uint64_t generation = OptionsGeneration(true);
		// The attach that made the only change since it loaded the options has them.
		if (!options_written_directly && generation == attach_options_generation + 1) {
			attach_options_generation = generation;
		}
	}
	if (event == XACT_EVENT_ABORT || event == XACT_EVENT_COMMIT) {
		options_written = false;
		options_written_directly = false;
		// Their cursors went with the transaction.
		dropped_dispatches.clear();
		serving_request = false;
		dispatched_after_write = false;
		worker_transaction_open = false;
	}
	if (event == XACT_EVENT_ABORT || event == XACT_EVENT_PARALLEL_ABORT || event == XACT_EVENT_COMMIT ||
	    event == XACT_EVENT_PARALLEL_COMMIT) {
		ReleaseDispatchedQueries();
	}
}

/* The worker's DuckDB transaction cannot roll back to a savepoint. */
static void
DuckLakeSubXactCallback_Cpp(SubXactEvent event) {
	if (event == SUBXACT_EVENT_START_SUB && !allow_subtransaction && worker_transaction_open) {
		throw duckdb::NotImplementedException("SAVEPOINT is not supported in DuckDB");
	}
}

static void
WorkerSubXactCallback(SubXactEvent event, SubTransactionId my_subid, SubTransactionId parent_subid, void *) {
	// C boundary: the throw must become a PG ERROR, not an uncaught C++ exception in a C frame.
	InvokeCPPFunc(DuckLakeSubXactCallback_Cpp, event);
	if (event == SUBXACT_EVENT_ABORT_SUB) {
		serving_request = false;
		if (dispatched_after_write) {
			backend_catalog_generation++;
		}
	}
	if (event == SUBXACT_EVENT_ABORT_SUB || event == SUBXACT_EVENT_COMMIT_SUB) {
		EndSubTransactionDispatches(event == SUBXACT_EVENT_COMMIT_SUB, my_subid, parent_subid);
	}
}

static std::string
DeparseForWorker(const Query *query) {
	std::string sql;
	const char *saved_catalog = deparse_catalog;
	deparse_catalog = BackendCatalogName();
	PG_TRY();
	{
		sql = pgducklake::DeparseQuery(query);
	}
	PG_FINALLY();
	{
		deparse_catalog = saved_catalog;
	}
	PG_END_TRY();
	return sql;
}

duckdb::unique_ptr<pgducklake::RemoteResult>
DispatchToWorker(const Query *query, ParamListInfo params, const char *sql_prefix, bool describe_only) {
	CheckDispatchable(query);
	CheckWorkerTransactionFree();
	CloseDroppedCursors();
	bool explains = sql_prefix && sql_prefix[0] != '\0';
	bool writes = query->commandType != CMD_SELECT && !describe_only && (!explains || strstr(sql_prefix, "ANALYZE"));
	if (writes && IsSubTransaction()) {
		throw duckdb::NotImplementedException("SAVEPOINT and subtransactions are not supported in DuckDB");
	}
	// A ducklake-only function (it may write, even while it is bound) is planned and run in a
	// transaction that ends with this one.
	bool forces_transaction = QueryReferencesDucklakeOnlyFunc((Node *)query, NULL);

	std::string sql = DeparseForWorker(query);
	if (explains) {
		sql = std::string(sql_prefix) + " " + sql;
	}
	if (TransactionIdIsValid(GetTopTransactionIdIfAny())) {
		dispatched_after_write = true;
	}
	/* A write outside a transaction block commits with its statement. */
	bool begins = !worker_transaction_open && (forces_transaction || (writes && IsInTransactionBlock(true)));
	worker_transaction_open |= begins;

	pgducklake::QueryFrame frame = WorkerFrame(std::move(sql));
	frame.begins_transaction = begins;
	frame.rewrite_output = explains;
	frame.describe_only = describe_only;
	frame.params = pgducklake::DispatchParameters(params);
	return DispatchQuery(std::move(frame));
}

void
InitDuckdbWorker() {
	RegisterXactCallback(WorkerXactCallback, nullptr);
	RegisterSubXactCallback(WorkerSubXactCallback, nullptr);
}

} // namespace pgducklake

extern "C" {

/*
 * DuckDB admin UDFs in the ducklake schema. ducklake.query(text) has no C
 * entry point: it is a ducklake_only_function SQL stub the planner rewrites
 * (DucklakeFunctionName) to DuckDB's query() table function.
 */
/* Row trigger on the ducklake_metadata table: the commit of this transaction makes other sessions attach again. */
PG_FUNCTION_INFO_V1(ducklake_options_trigger);
Datum
ducklake_options_trigger(PG_FUNCTION_ARGS) {
	if (!CALLED_AS_TRIGGER(fcinfo)) {
		elog(ERROR, "not fired by trigger manager");
	}
	pgducklake::options_written = true;
	pgducklake::options_written_directly |= !pgducklake::serving_request;
	return (Datum)0;
}

PG_FUNCTION_INFO_V1(ducklake_recycle_ddb);
Datum
ducklake_recycle_ddb(PG_FUNCTION_ARGS) {
	// The worker connection may hold a DuckDB transaction tied to the current PG transaction.
	PreventInTransactionBlock(true, "ducklake.recycle_ddb()");
	pgducklake::ResetWorkerSession();
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(ducklake_duckdb_raw_query);
Datum
ducklake_duckdb_raw_query(PG_FUNCTION_ARGS) {
	if (PG_ARGISNULL(0))
		ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED), errmsg("query must not be NULL")));
	const char *query = text_to_cstring(PG_GETARG_TEXT_PP(0));
	try {
		pgducklake::QueryInWorker(query, true);
	} catch (const std::exception &e) {
		ereport(ERROR, (pgducklake::DuckDBErrorFields(e), errmsg("%s", pgducklake::DuckDBErrorMessage(e).c_str())));
	}
	PG_RETURN_VOID();
}

/* ducklake.worker_stats(): one row; the columns are NULL while no worker is registered for this database. */
DECLARE_PG_FUNCTION(ducklake_worker_stats) {
	ReturnSetInfo *rsinfo = (ReturnSetInfo *)fcinfo->resultinfo;
	if (!rsinfo || !IsA(rsinfo, ReturnSetInfo) || !(rsinfo->allowedModes & SFRM_Materialize)) {
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("worker_stats must be called in a materializing set context")));
	}

	TupleDesc tupdesc;
	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE) {
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("return type must be a row type")));
	}

	MemoryContext old_context = MemoryContextSwitchTo(rsinfo->econtext->ecxt_per_query_memory);
	Tuplestorestate *tupstore = tuplestore_begin_heap(true, false, work_mem);
	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = tupstore;
	rsinfo->setDesc = BlessTupleDesc(tupdesc);
	MemoryContextSwitchTo(old_context);

	pgducklake::WorkerStats stats = {};
	bool registered = pgducklake::GetWorkerStats(stats);
	Datum values[7] = {Int32GetDatum(stats.pid),
	                   Int32GetDatum(stats.active_sessions),
	                   Int64GetDatum((int64)stats.total_sessions),
	                   Int32GetDatum(stats.arena_pages),
	                   Int32GetDatum(stats.free_arena_pages),
	                   Int64GetDatum((int64)stats.page_requests),
	                   Int64GetDatum((int64)stats.lent_pages)};
	bool nulls[7] = {!registered, !registered, !registered, !registered, !registered, !registered, !registered};
	tuplestore_putvalues(tupstore, rsinfo->setDesc, values, nulls);
	return (Datum)0;
}

} // extern "C"
