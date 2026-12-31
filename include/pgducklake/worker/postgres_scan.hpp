#pragma once

#include "duckdb.hpp"

#include "duckdb/common/enums/order_type.hpp"

#include "pgducklake/pg/declarations.hpp"

#include "pgducklake/pg/cpp_only_file.hpp" // Must be last include.

namespace pgducklake {

struct PostgresOrderBySpec {
	PostgresOrderBySpec()
	    : column_index(0), order_type(duckdb::OrderType::ASCENDING), null_order(duckdb::OrderByNullType::ORDER_DEFAULT),
	      column_name() {
	}
	duckdb::idx_t column_index;
	duckdb::OrderType order_type;
	duckdb::OrderByNullType null_order;
	duckdb::string column_name;
};

// The worker's scan of a PostgreSQL relation, as EXPLAIN names it. Its bind data is a PostgresScanFunctionData.
constexpr const char *POSTGRES_SCAN_FUNCTION = "pgduckdb_postgres_scan";

struct PostgresScanFunctionData : public duckdb::TableFunctionData {
	std::string schema;
	std::string table;
	// Quoted, one per table column, in DuckDB column order.
	duckdb::vector<duckdb::string> column_names;
	// Whether Postgres compares the values of the column by their bytes, like DuckDB does; one per table column.
	duckdb::vector<bool> byte_ordered_columns;
	duckdb::vector<PostgresOrderBySpec> order_bys;
	// Set when a Top-N (ORDER BY + LIMIT) is pushed: emit LIMIT/OFFSET in the scan query.
	duckdb::optional_idx limit;
	duckdb::idx_t offset = 0;
	uint64_t cardinality = 0;
};

// TableFunction::cardinality and TableFunction::to_string of the scan.
duckdb::unique_ptr<duckdb::NodeStatistics> PostgresScanCardinality(duckdb::ClientContext &context,
                                                                   const duckdb::FunctionData *data);
duckdb::InsertionOrderPreservingMap<duckdb::string> PostgresScanToString(duckdb::TableFunctionToStringInput &input);
// Worker: asks the session's backend whether a btree index of the scanned relation returns the rows in the
// order of `orders`, whose columns have the attribute numbers `order_attrs`.
bool PostgresScanIndexSupportsOrder(duckdb::ClientContext &context, const PostgresScanFunctionData &bind_data,
                                    const duckdb::vector<AttrNumber> &order_attrs,
                                    const duckdb::vector<PostgresOrderBySpec> &orders);

// The scan's SELECT with its projection and pushed-down filters, order and limit, free
// of PostgreSQL calls. `relation` is already quoted; `output_columns` receives the table
// columns the query returns.
duckdb::string PostgresScanQuery(const duckdb::TableFunctionInitInput &input, const duckdb::string &relation,
                                 duckdb::vector<duckdb::column_t> &output_columns);
// True when the scan needs only the number of rows; PostgresScanQuery then counts them.
bool PostgresScanCountsOnly(const duckdb::TableFunctionInitInput &input);
// TableFunction::pushdown_expression: the filters PostgresScanQuery can express.
bool PostgresScanPushdownExpression(duckdb::ClientContext &context, const duckdb::LogicalGet &get,
                                    duckdb::Expression &expr);

} // namespace pgducklake
