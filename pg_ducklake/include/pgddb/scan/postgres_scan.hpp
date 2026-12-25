#pragma once

#include "duckdb.hpp"

#include <optional>

#include "duckdb/common/enums/order_type.hpp"

#include "pgddb/pg/declarations.hpp"
#include "pgddb/utility/allocator.hpp"

#include "pgddb/scan/postgres_table_reader.hpp"

#include "pgddb/utility/cpp_only_file.hpp" // Must be last include.

namespace pgddb {

struct PostgresScanGlobalState : public duckdb::GlobalTableFunctionState {
	explicit PostgresScanGlobalState(Snapshot, Relation rel, const duckdb::TableFunctionInitInput &input);
	~PostgresScanGlobalState();
	idx_t
	MaxThreads() const override {
		return max_threads;
	}
	void ConstructTableScanQuery(const duckdb::TableFunctionInitInput &input);
	bool RegisterLocalState();
	void UnregisterLocalState();

private:
	PostgresScanGlobalState(const PostgresScanGlobalState &) = delete;
	PostgresScanGlobalState &operator=(const PostgresScanGlobalState &) = delete;

public:
	Snapshot snapshot;
	Relation rel;
	TupleDesc table_tuple_desc;
	bool count_tuples_only;
	duckdb::vector<AttrNumber> output_columns;
	std::atomic<std::uint32_t> total_row_count;
	std::atomic<std::int32_t> registered_local_states;
	std::ostringstream scan_query;
	duckdb::shared_ptr<PostgresTableReader> table_reader_global_state;
	MemoryContext duckdb_scan_memory_ctx;
	idx_t max_threads;
};

#define LOCAL_STATE_SLOT_BATCH_SIZE 32
struct PostgresScanLocalState : public duckdb::LocalTableFunctionState {
	PostgresScanLocalState(PostgresScanGlobalState *global_state);
	~PostgresScanLocalState() override;

	PostgresScanGlobalState *global_state;
	TupleTableSlot *slots[LOCAL_STATE_SLOT_BATCH_SIZE];
	std::vector<uint8_t> minimal_tuple_buffer[LOCAL_STATE_SLOT_BATCH_SIZE];

	size_t output_vector_size;
	bool exhausted_scan;

private:
	PostgresScanLocalState(const PostgresScanLocalState &) = delete;
	PostgresScanLocalState &operator=(const PostgresScanLocalState &) = delete;
};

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
	PostgresScanFunctionData(Relation rel, uint64_t cardinality, Snapshot snapshot);
	~PostgresScanFunctionData() override;
	// The relation's name as EXPLAIN shows it.
	virtual duckdb::string TableName() const;
	// True if a btree index returns the rows in the order of `orders`, whose
	// columns have the attribute numbers `order_attrs`.
	virtual bool IndexSupportsOrder(duckdb::ClientContext &context, const duckdb::vector<AttrNumber> &order_attrs,
	                                const duckdb::vector<PostgresOrderBySpec> &orders) const;
	duckdb::vector<duckdb::string> complex_filters;
	duckdb::vector<PostgresOrderBySpec> order_bys;
	// Set when a Top-N (ORDER BY + LIMIT) is pushed: emit LIMIT/OFFSET in the scan query.
	duckdb::optional_idx limit;
	duckdb::idx_t offset;
	Relation rel;
	uint64_t cardinality;
	Snapshot snapshot;

private:
	PostgresScanFunctionData(const PostgresScanFunctionData &) = delete;
	PostgresScanFunctionData &operator=(const PostgresScanFunctionData &) = delete;
};

struct PostgresScanTableFunction : public duckdb::TableFunction {
	PostgresScanTableFunction();

	static duckdb::unique_ptr<duckdb::GlobalTableFunctionState>
	PostgresScanInitGlobal(duckdb::ClientContext &context, duckdb::TableFunctionInitInput &input);

	static duckdb::unique_ptr<duckdb::LocalTableFunctionState>
	PostgresScanInitLocal(duckdb::ExecutionContext &context, duckdb::TableFunctionInitInput &input,
	                      duckdb::GlobalTableFunctionState *gstate);

	static void PostgresScanFunction(duckdb::ClientContext &context, duckdb::TableFunctionInput &data,
	                                 duckdb::DataChunk &output);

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

extern int duckdb_threads_for_postgres_scan;

} // namespace pgddb
