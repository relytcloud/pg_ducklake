#pragma once

#include "duckdb/optimizer/optimizer_extension.hpp"

#include "pgducklake/pg/declarations.hpp"

namespace pgducklake {

struct PostgresOrderBySpec;

// True if a valid, non-partial btree index of `rel` leads with the columns
// `order_attrs` in the order of `orders`, scanned forward or backward.
bool PostgresIndexSupportsOrder(Relation rel, const duckdb::vector<AttrNumber> &order_attrs,
                                const duckdb::vector<PostgresOrderBySpec> &orders);

// Pushes ORDER BY / Top-N into the Postgres scan when a btree index can produce
// the requested ordering. Registered on the worker's DuckDB instance.
// OptimizerExtension is a by-value struct of callbacks; this subclass just
// wires optimize_function in its ctor.
class PostgresOrderPushdownOptimizer : public duckdb::OptimizerExtension {
public:
	PostgresOrderPushdownOptimizer();
};

} // namespace pgducklake
