#pragma once

#include "pgducklake/pg/declarations.hpp"

namespace pgducklake::pg {
extern const char *GetConfigOption(const char *name, bool missing_ok = false, bool restrict_privileged = true);
}
