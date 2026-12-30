#pragma once

#include "string"
#include "pgducklake/pg/declarations.hpp"

namespace pgducklake::pg {

std::string GetArgString(FunctionCallInfo info, int argno);
std::string DatumToString(Datum datum);

} // namespace pgducklake::pg
