#pragma once

extern "C" {
#include "postgres.h"
#include "nodes/extensible.h"
}

namespace pgducklake {

extern CustomScanMethods scan_methods;
void RegisterScanNode();

} // namespace pgducklake
