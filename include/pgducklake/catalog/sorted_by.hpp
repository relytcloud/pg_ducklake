#pragma once

#include "pgducklake/catalog/catalog_sync.hpp"

#include <string>
#include <vector>

#include "pgducklake/pg/declarations.hpp"

namespace pgducklake {

struct SortedIndexDrop {
	Oid index_oid;
	Oid table_oid;
};

void ApplyCreateSortedIndex(const std::string &query);

std::vector<SortedIndexDrop> FindSortedIndexDrops(DropStmt *drop);
void HandleDropSortedIndex(const std::vector<SortedIndexDrop> &drops);

// Both require an active SPI connection with in_metadata_sync = true.
void CreateSortedIndexForTable(Oid relid, const char *sort_spec);
void DropSortedIndexForTable(Oid relid);

void SyncSortKeys(const char *snapshot_id);

} // namespace pgducklake
