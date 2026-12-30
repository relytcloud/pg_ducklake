#include "pgducklake/pg/declarations.hpp"
#include "duckdb/main/profiler/profiler_print_format.hpp"

namespace pgducklake::pg {
void ExplainPropertyText(const char *qlabel, const char *value, ExplainState *es);

duckdb::ProfilerPrintFormat DuckdbExplainFormat(ExplainState *es);

bool IsExplainAnalyze(ExplainState *es);
} // namespace pgducklake::pg
