#pragma once

#include "duckdb.hpp"

#include <optional>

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

struct PostgresScanFunctionData : public duckdb::TableFunctionData {
	explicit PostgresScanFunctionData(uint64_t cardinality);
	~PostgresScanFunctionData() override;
	// The relation's name as EXPLAIN shows it.
	virtual duckdb::string TableName() const = 0;
	// True if a btree index returns the rows in the order of `orders`, whose
	// columns have the attribute numbers `order_attrs`.
	virtual bool IndexSupportsOrder(duckdb::ClientContext &context, const duckdb::vector<AttrNumber> &order_attrs,
	                                const duckdb::vector<PostgresOrderBySpec> &orders) const = 0;
	duckdb::vector<duckdb::string> complex_filters;
	duckdb::vector<PostgresOrderBySpec> order_bys;
	// Set when a Top-N (ORDER BY + LIMIT) is pushed: emit LIMIT/OFFSET in the scan query.
	duckdb::optional_idx limit;
	duckdb::idx_t offset;
	uint64_t cardinality;

private:
	PostgresScanFunctionData(const PostgresScanFunctionData &) = delete;
	PostgresScanFunctionData &operator=(const PostgresScanFunctionData &) = delete;
};

// TableFunction callbacks shared by scans whose bind data is a PostgresScanFunctionData.
struct PostgresScanTableFunction {
	static duckdb::unique_ptr<duckdb::NodeStatistics> PostgresScanCardinality(duckdb::ClientContext &context,
	                                                                          const duckdb::FunctionData *data);
	static duckdb::InsertionOrderPreservingMap<duckdb::string> ToString(duckdb::TableFunctionToStringInput &input);
};

// The scan's SELECT with its projection and pushed-down filters, order and limit, free
// of PostgreSQL calls. The bind data is a PostgresScanFunctionData; `relation` and
// `column_names` (one per table column, in DuckDB column order) are already quoted;
// `output_columns` receives the table columns the query returns.
duckdb::string PostgresScanQuery(const duckdb::TableFunctionInitInput &input, const duckdb::string &relation,
                                 const duckdb::vector<duckdb::string> &column_names,
                                 duckdb::vector<duckdb::column_t> &output_columns);
// True when the scan needs only the number of rows; PostgresScanQuery then counts them.
bool PostgresScanCountsOnly(const duckdb::TableFunctionInitInput &input);
// TableFunction::pushdown_expression: the filters PostgresScanQuery can express.
bool PostgresScanPushdownExpression(duckdb::ClientContext &context, const duckdb::LogicalGet &get,
                                    duckdb::Expression &expr);

} // namespace pgducklake
