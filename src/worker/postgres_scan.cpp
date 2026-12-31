#include <duckdb/common/string_util.hpp>
#include <duckdb/common/types.hpp>
#include <duckdb/planner/filter/expression_filter.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_between_expression.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/table_filter_set.hpp>

#include "pgducklake/worker/postgres_scan.hpp"

#include <numeric>
#include <optional>

namespace pgducklake {

namespace {

std::optional<duckdb::string> ExpressionToString(const duckdb::Expression &expr, const duckdb::string &column_name,
                                                 bool byte_order);

duckdb::string
FilterJoin(duckdb::vector<duckdb::string> &filters, duckdb::string &&delimiter) {
	return std::accumulate(filters.begin() + 1, filters.end(), filters[0],
	                       [&delimiter](duckdb::string l, duckdb::string r) { return l + delimiter + r; });
}

// " ASC|DESC [NULLS FIRST|NULLS LAST]" suffix for one ORDER BY key. The direction
// is always spelled out so the emitted SQL and the EXPLAIN label are unambiguous.
duckdb::string
OrderSuffix(duckdb::OrderType order_type, duckdb::OrderByNullType null_order) {
	duckdb::string out = order_type == duckdb::OrderType::DESCENDING ? " DESC" : " ASC";
	if (null_order == duckdb::OrderByNullType::NULLS_FIRST) {
		out += " NULLS FIRST";
	} else if (null_order == duckdb::OrderByNullType::NULLS_LAST) {
		out += " NULLS LAST";
	}
	return out;
}

std::optional<duckdb::string>
FuncArgToLikeString(const duckdb::string &func_name, const duckdb::Expression &expr) {
	if (expr.GetExpressionType() != duckdb::ExpressionType::VALUE_CONSTANT) {
		// Needle must be a literal VARCHAR so we can append the '%' wildcard for a PG LIKE pattern.
		return std::nullopt;
	}

	auto &value = expr.Cast<duckdb::BoundConstantExpression>().GetValue();
	if (value.IsNull()) {
		return "NULL";
	} else if (value.type().id() != duckdb::LogicalTypeId::VARCHAR) {
		return std::nullopt;
	}

	auto str_val = duckdb::StringUtil::Replace(value.ToString(), "'", "''");
	str_val = duckdb::StringUtil::Replace(str_val, "\\", "\\\\");
	str_val = duckdb::StringUtil::Replace(str_val, "%", "\\%");
	str_val = duckdb::StringUtil::Replace(str_val, "_", "\\_");
	if (func_name == "contains") {
		return "'%" + str_val + "%'";
	} else if (func_name == "suffix") {
		return "'%" + str_val + "'";
	} else if (func_name == "prefix") {
		return "'" + str_val + "%'";
	} else {
		throw duckdb::Exception(duckdb::ExceptionType::EXECUTOR, "Unsupported function: '" + func_name + "'");
	}
}

std::optional<duckdb::string>
FuncToLikeString(const duckdb::string &func_name, const duckdb::BoundFunctionExpression &func_expr,
                 const duckdb::string &column_name, bool byte_order) {
	auto &children = func_expr.GetChildren();
	if (children.size() < 2 || children.size() > 3) {
		return std::nullopt;
	}

	auto &haystack = *children[0];
	auto &needle = *children[1];

	if (haystack.GetReturnType() != duckdb::LogicalTypeId::VARCHAR) {
		return std::nullopt;
	}

	auto haystack_str = ExpressionToString(haystack, column_name, byte_order);
	if (!haystack_str) {
		return std::nullopt;
	}

	auto needle_str = func_name == "like_escape" || func_name == "ilike_escape"
	                      ? ExpressionToString(needle, column_name, byte_order)
	                      : FuncArgToLikeString(func_name, needle);
	if (!needle_str) {
		return std::nullopt;
	}

	std::ostringstream oss;
	oss << *haystack_str;
	if (func_name == "ilike_escape") {
		oss << " ILIKE ";
	} else {
		oss << " LIKE ";
	}

	oss << *needle_str;

	if (children.size() == 3) {
		auto &escape_char = *children[2];
		auto escape_str = ExpressionToString(escape_char, column_name, byte_order);
		if (!escape_str) {
			return std::nullopt;
		} else if (*escape_str != "'\\'") {
			oss << " ESCAPE " << *escape_str;
		}
	}
	return oss.str();
}

/*
 * DuckDB compares strings by their bytes, Postgres by the collation of the column. A filter DuckDB leaves to the scan
 * may use the collation, but an optional filter (e.g. the bounds of the keys of a join) has to keep every row DuckDB
 * keeps: bounds like 'Z0' and 'a9' are the other way around in most collations. Equality needs no change, and with
 * the collation of the column Postgres can use an index.
 */
duckdb::string
ByteOrderedOperand(const duckdb::Expression &operand, const duckdb::string &operand_str, bool byte_order) {
	auto &type = operand.GetReturnType();
	if (!byte_order || type.id() != duckdb::LogicalTypeId::VARCHAR || type.IsJSONType()) {
		return operand_str;
	}
	return operand_str + " COLLATE \"C\"";
}

/* The filter as Postgres SQL, if it can be written as such; byte_order: see ByteOrderedOperand. */
std::optional<duckdb::string>
ExpressionToString(const duckdb::Expression &expr, const duckdb::string &column_name, bool byte_order) {
	switch (expr.GetExpressionType()) {
	case duckdb::ExpressionType::OPERATOR_NOT: {
		auto &not_expr = expr.Cast<duckdb::BoundOperatorExpression>();
		auto arg_str = ExpressionToString(*not_expr.GetChildren()[0], column_name, byte_order);
		if (!arg_str) {
			return std::nullopt;
		}
		return "NOT (" + *arg_str + ")";
	}

	case duckdb::ExpressionType::OPERATOR_IS_NULL:
	case duckdb::ExpressionType::OPERATOR_IS_NOT_NULL: {
		auto &is_null_expr = expr.Cast<duckdb::BoundOperatorExpression>();
		auto arg_str = ExpressionToString(*is_null_expr.GetChildren()[0], column_name, byte_order);
		if (!arg_str) {
			return std::nullopt;
		}
		auto operator_str =
		    (expr.GetExpressionType() == duckdb::ExpressionType::OPERATOR_IS_NULL ? "IS NULL" : "IS NOT NULL");
		return "(" + *arg_str + ") " + operator_str;
	}

	case duckdb::ExpressionType::COMPARE_IN:
	case duckdb::ExpressionType::COMPARE_NOT_IN: {
		auto &children = expr.Cast<duckdb::BoundOperatorExpression>().GetChildren();
		auto arg_str = ExpressionToString(*children[0], column_name, byte_order);
		if (!arg_str) {
			return std::nullopt;
		}
		duckdb::vector<duckdb::string> values;
		for (idx_t i = 1; i < children.size(); i++) {
			auto value_str = ExpressionToString(*children[i], column_name, byte_order);
			if (!value_str) {
				return std::nullopt;
			}
			values.emplace_back(*value_str);
		}
		auto operator_str = expr.GetExpressionType() == duckdb::ExpressionType::COMPARE_IN ? " IN (" : " NOT IN (";
		return *arg_str + operator_str + FilterJoin(values, ", ") + ")";
	}

	case duckdb::ExpressionType::COMPARE_EQUAL:
	case duckdb::ExpressionType::COMPARE_NOTEQUAL:
	case duckdb::ExpressionType::COMPARE_LESSTHAN:
	case duckdb::ExpressionType::COMPARE_GREATERTHAN:
	case duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO:
	case duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO:
	case duckdb::ExpressionType::COMPARE_DISTINCT_FROM:
	case duckdb::ExpressionType::COMPARE_NOT_DISTINCT_FROM: {
		auto &comp_expr = expr.Cast<duckdb::BoundFunctionExpression>();
		auto &arg0 = duckdb::BoundComparisonExpression::Left(comp_expr);
		auto arg0_str = ExpressionToString(arg0, column_name, byte_order);
		auto arg1_str =
		    ExpressionToString(duckdb::BoundComparisonExpression::Right(comp_expr), column_name, byte_order);
		if (!arg0_str || !arg1_str) {
			return std::nullopt;
		}
		bool is_equality = expr.GetExpressionType() == duckdb::ExpressionType::COMPARE_EQUAL ||
		                   expr.GetExpressionType() == duckdb::ExpressionType::COMPARE_NOT_DISTINCT_FROM;
		if (!is_equality) {
			arg0_str = ByteOrderedOperand(arg0, *arg0_str, byte_order);
		}
		return "(" + *arg0_str + " " + duckdb::ExpressionTypeToOperator(expr.GetExpressionType()) + " " + *arg1_str +
		       ")";
	}

	case duckdb::ExpressionType::COMPARE_BETWEEN: {
		auto &between_expr = expr.Cast<duckdb::BoundFunctionExpression>();
		auto &input = duckdb::BoundBetweenExpression::Input(between_expr);
		auto input_str = ExpressionToString(input, column_name, byte_order);
		auto lower_str =
		    ExpressionToString(duckdb::BoundBetweenExpression::LowerBound(between_expr), column_name, byte_order);
		auto upper_str =
		    ExpressionToString(duckdb::BoundBetweenExpression::UpperBound(between_expr), column_name, byte_order);
		if (!input_str || !lower_str || !upper_str) {
			return std::nullopt;
		}
		input_str = ByteOrderedOperand(input, *input_str, byte_order);

		auto lower_comp = duckdb::BoundBetweenExpression::LowerComparisonType(between_expr);
		auto upper_comp = duckdb::BoundBetweenExpression::UpperComparisonType(between_expr);

		return "((" + *input_str + " " + duckdb::ExpressionTypeToOperator(lower_comp) + " " + *lower_str + ") AND (" +
		       *input_str + " " + duckdb::ExpressionTypeToOperator(upper_comp) + " " + *upper_str + "))";
	}

	case duckdb::ExpressionType::CONJUNCTION_AND:
	case duckdb::ExpressionType::CONJUNCTION_OR: {
		auto &comp_expr = expr.Cast<duckdb::BoundConjunctionExpression>();
		std::string query_filters;

		for (auto &child : comp_expr.GetChildren()) {
			auto child_str = ExpressionToString(*child, column_name, byte_order);
			if (!child_str) {
				return std::nullopt;
			}
			if (!query_filters.empty()) {
				query_filters += " " + duckdb::ExpressionTypeToOperator(expr.GetExpressionType()) + " ";
			}
			query_filters += *child_str;
		}
		return "(" + query_filters + ")";
	}

	case duckdb::ExpressionType::BOUND_FUNCTION: {
		auto &func_expr = expr.Cast<duckdb::BoundFunctionExpression>();
		const auto &func_name = func_expr.Function().GetName().GetIdentifierName();
		auto &children = func_expr.GetChildren();
		if (func_name == "contains" || func_name == "suffix" || func_name == "prefix" || func_name == "like_escape" ||
		    func_name == "ilike_escape") {
			return FuncToLikeString(func_name, func_expr, column_name, byte_order);
		}

		if (func_name == "lower" || func_name == "upper") {
			auto child_str = ExpressionToString(*children[0], column_name, byte_order);
			if (!child_str) {
				return std::nullopt;
			}
			return func_name + "(" + *child_str + ")";
		}

		if ((func_name == "~~" || func_name == "!~~") && children.size() == 2 && func_expr.IsOperator()) {
			auto &haystack = *children[0];
			if (haystack.GetReturnType() != duckdb::LogicalTypeId::VARCHAR) {
				return std::nullopt;
			}
			auto child_str0 = ExpressionToString(*children[0], column_name, byte_order);
			auto child_str1 = ExpressionToString(*children[1], column_name, byte_order);
			if (!child_str0 || !child_str1) {
				return std::nullopt;
			}
			return child_str0->append(" OPERATOR(pg_catalog." + func_name + ") ").append(*child_str1);
		}

		return std::nullopt;
	}

	case duckdb::ExpressionType::BOUND_REF:
	case duckdb::ExpressionType::BOUND_COLUMN_REF:
		return column_name;

	case duckdb::ExpressionType::VALUE_CONSTANT: {
		auto &value = expr.Cast<duckdb::BoundConstantExpression>().GetValue();
		if (value.IsNull()) {
			return "NULL";
		}
		// DuckDB writes lists as [1, 2], which Postgres can't parse; DuckDB evaluates such a filter itself.
		if (value.type().IsNested()) {
			return std::nullopt;
		}
		// DuckDB's syntax for float constants ('nan'::DOUBLE, 1e1000, NUMERIC-typed literals) is not Postgres's;
		// ToString is the shortest round-tripping text, which the Postgres float types accept.
		if (value.type().id() == duckdb::LogicalTypeId::FLOAT) {
			return "'" + value.ToString() + "'::pg_catalog.float4";
		}
		if (value.type().id() == duckdb::LogicalTypeId::DOUBLE) {
			return "'" + value.ToString() + "'::pg_catalog.float8";
		}
		// DuckDB writes a blob with escapes for some of its bytes; Postgres needs all bytes as one hexadecimal number.
		if (value.type().id() == duckdb::LogicalTypeId::BLOB) {
			duckdb::string hex;
			for (unsigned char byte : duckdb::StringValue::Get(value)) {
				hex += duckdb::StringUtil::Format("%02x", static_cast<int>(byte));
			}
			return "'\\x" + hex + "'::pg_catalog.bytea";
		}
		return value.ToSQLString();
	}

	default:
		return std::nullopt;
	}
}

} // namespace

static std::optional<duckdb::string>
ExtractQueryFilters(const duckdb::Expression &expr, const char *column_name, bool is_byte_ordered_column,
                    bool is_inside_optional_filter) {
	is_inside_optional_filter |= duckdb::ExpressionFilter::IsOptionalExpression(expr);

	if (duckdb::ExpressionFilter::IsRootOptionalExpression(expr)) {
		auto child = duckdb::ExpressionFilter::GetOptionalFilterChild(expr);
		return child ? ExtractQueryFilters(*child, column_name, is_byte_ordered_column, true) : std::nullopt;
	}

	if (expr.GetExpressionType() == duckdb::ExpressionType::CONJUNCTION_AND) {
		duckdb::vector<duckdb::string> child_filters;
		for (auto &child : expr.Cast<duckdb::BoundConjunctionExpression>().GetChildren()) {
			if (auto child_filter =
			        ExtractQueryFilters(*child, column_name, is_byte_ordered_column, is_inside_optional_filter)) {
				child_filters.emplace_back(*child_filter);
			}
		}
		if (child_filters.empty()) {
			return std::nullopt;
		}
		return "(" + FilterJoin(child_filters, " AND ") + ")";
	}

	/* DuckDB combines the join filters of all uses of a CTE with OR, so the optional filters can be in its branches. */
	if (expr.GetExpressionType() == duckdb::ExpressionType::CONJUNCTION_OR) {
		duckdb::vector<duckdb::string> child_filters;
		for (auto &child : expr.Cast<duckdb::BoundConjunctionExpression>().GetChildren()) {
			auto child_filter =
			    ExtractQueryFilters(*child, column_name, is_byte_ordered_column, is_inside_optional_filter);
			/* A branch that cannot be written as SQL can match any row, and so can the whole OR. */
			if (!child_filter) {
				return std::nullopt;
			}
			child_filters.emplace_back(*child_filter);
		}
		return "(" + FilterJoin(child_filters, " OR ") + ")";
	}

	/* Postgres can only use an index of the column for a comparison with the collation of the column. */
	bool byte_order = is_inside_optional_filter && !is_byte_ordered_column;
	auto filter = ExpressionToString(expr, column_name, byte_order);
	if (!filter && !is_inside_optional_filter) {
		throw duckdb::Exception(duckdb::ExceptionType::EXECUTOR, "Invalid Filter: " + expr.ToString());
	}
	return filter;
}

duckdb::string
PostgresScanQuery(const duckdb::TableFunctionInitInput &input, const duckdb::string &relation,
                  duckdb::vector<duckdb::column_t> &output_columns) {
	const auto &bind_data = input.bind_data->Cast<PostgresScanFunctionData>();
	const auto &column_names = bind_data.column_names;
	if (PostgresScanCountsOnly(input)) {
		return "SELECT COUNT(*) FROM " + relation;
	}
	// Filters are emitted in table column order.
	duckdb::map<duckdb::column_t, duckdb::idx_t> scan_index_by_column;
	duckdb::idx_t scan_index = 0;
	for (const auto &col_id : input.column_ids) {
		scan_index_by_column[col_id] = scan_index++;
	}

	// Use projection_ids when filter-only columns can be dropped, else column_ids so all read columns flow up.
	if (input.CanRemoveFilterColumns()) {
		for (const auto &projection_id : input.projection_ids) {
			output_columns.emplace_back(input.column_ids[projection_id]);
		}
	} else {
		for (const auto &column_id : input.column_ids) {
			output_columns.emplace_back(column_id);
		}
	}

	std::ostringstream scan_query;
	scan_query << "SELECT ";
	bool first = true;
	for (auto const &column : output_columns) {
		if (!first) {
			scan_query << ", ";
		}
		first = false;
		scan_query << column_names[column];
	}
	scan_query << " FROM " << relation;

	duckdb::vector<duckdb::string> query_filters;
	auto table_filters = input.filters.get();
	for (auto const &[column, duckdb_scanned_index] : scan_index_by_column) {
		if (!table_filters) {
			break;
		}
		auto filter = table_filters->TryGetFilterByColumnIndex(duckdb::ProjectionIndex(duckdb_scanned_index));
		if (!filter) {
			continue;
		}
		auto &expr = duckdb::ExpressionFilter::GetExpressionFilter(*filter, "PostgresScan").expr;
		if (auto column_query_filters = ExtractQueryFilters(*expr, column_names[column].c_str(),
		                                                    bind_data.byte_ordered_columns[column], false)) {
			query_filters.emplace_back(*column_query_filters);
		}
	}

	if (query_filters.size()) {
		scan_query << " WHERE ";
		scan_query << FilterJoin(query_filters, " AND ");
	}

	if (!bind_data.order_bys.empty()) {
		scan_query << " ORDER BY ";
		bool first_order = true;
		for (auto const &order_spec : bind_data.order_bys) {
			if (order_spec.column_index >= input.column_ids.size()) {
				throw duckdb::Exception(duckdb::ExceptionType::EXECUTOR,
				                        "Invalid ORDER BY column index for Postgres scan");
			}
			if (!first_order) {
				scan_query << ", ";
			}
			first_order = false;
			scan_query << column_names[input.column_ids[order_spec.column_index]]
			           << OrderSuffix(order_spec.order_type, order_spec.null_order);
		}

		// A Top-N pushdown also carries LIMIT/OFFSET; only meaningful alongside ORDER BY.
		if (bind_data.limit.IsValid()) {
			scan_query << " LIMIT " << bind_data.limit.GetIndex();
			if (bind_data.offset > 0) {
				scan_query << " OFFSET " << bind_data.offset;
			}
		}
	}
	return scan_query.str();
}

bool
PostgresScanCountsOnly(const duckdb::TableFunctionInitInput &input) {
	return input.column_ids.size() == 1 && input.column_ids[0] == UINT64_MAX;
}

bool
PostgresScanPushdownExpression(duckdb::ClientContext &, const duckdb::LogicalGet &, duckdb::Expression &expr) {
	return ExpressionToString(expr, "dummy", false) != std::nullopt;
}

duckdb::InsertionOrderPreservingMap<duckdb::string>
PostgresScanToString(duckdb::TableFunctionToStringInput &input) {
	auto &bind_data = input.bind_data->Cast<PostgresScanFunctionData>();
	duckdb::InsertionOrderPreservingMap<duckdb::string> result;
	result["Table"] = bind_data.table;
	if (!bind_data.order_bys.empty()) {
		duckdb::vector<duckdb::string> order_descriptions;
		order_descriptions.reserve(bind_data.order_bys.size());
		for (auto const &order_spec : bind_data.order_bys) {
			duckdb::string description = order_spec.column_name.empty()
			                                 ? duckdb::string("#") + std::to_string(order_spec.column_index)
			                                 : order_spec.column_name;
			description += OrderSuffix(order_spec.order_type, order_spec.null_order);
			order_descriptions.push_back(std::move(description));
		}
		result["Order By"] = duckdb::StringUtil::Join(order_descriptions, ", ");
	}
	if (bind_data.limit.IsValid()) {
		duckdb::string limit_desc = std::to_string(bind_data.limit.GetIndex());
		if (bind_data.offset > 0) {
			limit_desc += " OFFSET " + std::to_string(bind_data.offset);
		}
		result["Limit"] = limit_desc;
	}
	return result;
}

duckdb::unique_ptr<duckdb::NodeStatistics>
PostgresScanCardinality(duckdb::ClientContext &, const duckdb::FunctionData *data) {
	auto &bind_data = data->Cast<PostgresScanFunctionData>();
	return duckdb::make_uniq<duckdb::NodeStatistics>(bind_data.cardinality, bind_data.cardinality);
}

} // namespace pgducklake
