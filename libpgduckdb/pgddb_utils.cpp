#include "pgddb/pgddb_duckdb.hpp"

#include <iomanip>
#include <sstream>

namespace pgddb {

duckdb::unique_ptr<duckdb::QueryResult>
DuckDBManager::QueryOrThrow(duckdb::ClientContext &context, const std::string &query) {
	auto res = context.Query(query, duckdb::QueryParameters());
	if (res->HasError()) {
		res->ThrowError();
	}
	return res;
}

void
AppendEscapedUri(std::ostringstream &oss, const char *str) {
	if (str == nullptr) {
		return;
	}

	while (*str) {
		char c = *str++;
		if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' ||
		    c == '.' || c == '~') {
			oss << c;
		} else {
			oss << '%' << std::setfill('0') << std::setw(2) << std::hex << std::uppercase
			    << static_cast<int>(static_cast<unsigned char>(c));
		}
	}
}

} // namespace pgddb
