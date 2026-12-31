#include "pgducklake/write/volatile_deletes.hpp"
#include "pgducklake/constants.hpp"
#include "pgducklake/worker/duckdb_worker.hpp"
#include "pgducklake/worker/metadata_manager.hpp"

#include <unordered_map>

#include <common/ducklake_row_helpers.hpp>
#include <duckdb/common/file_system.hpp>
#include <duckdb/common/sql_identifier.hpp>
#include <duckdb/function/table_function.hpp>
#include <storage/ducklake_catalog.hpp>
#include <storage/ducklake_delete.hpp>
#include <storage/ducklake_delete_filter.hpp>
#include <storage/ducklake_metadata_manager.hpp>
#include <storage/ducklake_position_bitmap.hpp>
#include <storage/ducklake_schema_entry.hpp>
#include <storage/ducklake_transaction.hpp>

namespace pgducklake {

using namespace duckdb;

namespace {

/* PostgreSQL SQL for the tombstones of the given slots: one row (data_file_id, positions) per data file. */
string
TombstoneQuery(idx_t relid, int slots) {
	auto slot_table = [&](int slot) {
		return StringUtil::Format("\"%s\".volatile_delete_%llu_%d", PGDUCKLAKE_PG_SCHEMA, relid, slot);
	};
	if (slots != 3) {
		return "SELECT data_file_id, positions FROM " + slot_table(slots == 2 ? 1 : 0);
	}
	return StringUtil::Format(R"(
		SELECT COALESCE(a.data_file_id, b.data_file_id) AS data_file_id,
		       COALESCE("%s"._merge_roaring_bitmap(a.positions, b.positions, false), a.positions, b.positions)
		           AS positions
		FROM %s a FULL JOIN %s b ON a.data_file_id = b.data_file_id)",
	                          PGDUCKLAKE_PG_SCHEMA, slot_table(0), slot_table(1));
}

/* The PostgreSQL table behind a DuckLake table, if it has a volatile buffer. */
optional_idx
VolatileRelid(ClientContext &session, DuckLakeTableEntry &table) {
	auto relation = SQLString::ToString(SQLQuotedIdentifier::ToString(table.ParentSchema().name.GetIdentifierName()) +
	                                    "." + SQLQuotedIdentifier::ToString(table.name.GetIdentifierName()));
	auto result = BackendQueryResult(session,
	                                 StringUtil::Format(R"(
		SELECT c.oid::bigint FROM pg_catalog.pg_class c
		WHERE c.oid = pg_catalog.to_regclass(%s)
		  AND pg_catalog.to_regclass('"%s".volatile_delete_' || c.oid || '_0') IS NOT NULL)",
	                                                    relation, PGDUCKLAKE_PG_SCHEMA),
	                                 true);
	if (result->HasError()) {
		result->ThrowError("Failed to look up the volatile buffer: ");
	}
	for (auto &row : *result) {
		return row.GetValue<idx_t>(0);
	}
	return optional_idx();
}

} // namespace

bool
HasVolatileBuffer(ClientContext &session, DuckLakeTableEntry &table) {
	return VolatileRelid(session, table).IsValid();
}

void
AddVolatileDeletes(ClientContext &session, DuckLakeTableEntry &table, vector<DuckLakeFileListEntry> &files) {
	if (files.empty()) {
		return;
	}
	auto relid = VolatileRelid(session, table);
	if (!relid.IsValid()) {
		return;
	}
	/* Read like the buffered rows are, so that a statement sees an UPDATE's tombstone and new row together. */
	auto result = BackendQueryResult(session, TombstoneQuery(relid.GetIndex(), 3), true);
	if (result->HasError()) {
		result->ThrowError("Failed to read the volatile buffer's tombstones: ");
	}
	std::unordered_map<idx_t, shared_ptr<const string>> deletes;
	for (auto &row : *result) {
		deletes[row.GetValue<idx_t>(0)] = make_shared_ptr<const string>(StringValue::Get(row.GetBaseValue(1)));
	}
	if (deletes.empty()) {
		return;
	}
	for (auto &file : files) {
		auto entry = file.file_id.IsValid() ? deletes.find(file.file_id.index) : deletes.end();
		if (entry != deletes.end()) {
			file.position_deletes = entry->second;
		}
	}
}

set<idx_t>
LockVolatileCompactionSources(ClientContext &session, DuckLakeTableEntry &table, idx_t snapshot_id,
                              const vector<idx_t> &data_file_ids) {
	set<idx_t> held_back;
	if (data_file_ids.empty()) {
		return held_back;
	}
	auto relid = VolatileRelid(session, table);
	if (!relid.IsValid()) {
		return held_back;
	}
	auto query = [&](const string &sql) {
		auto result = BackendQueryResult(session, sql);
		if (result->HasError()) {
			result->ThrowError("Failed to lock the data files of a compaction: ");
		}
		return result;
	};
	/* A flush takes the same table lock, so the generation stays and the frozen slot is not being written out. */
	auto state = query(StringUtil::Format(R"(
		LOCK TABLE %s.%s IN SHARE UPDATE EXCLUSIVE MODE;
		SELECT generation, pg_catalog.current_setting('transaction_isolation') = 'read committed'
		FROM "%s".volatile_buffer WHERE relid = %llu)",
	                                      SQLQuotedIdentifier::ToString(table.ParentSchema().name.GetIdentifierName()),
	                                      SQLQuotedIdentifier::ToString(table.name.GetIdentifierName()),
	                                      PGDUCKLAKE_PG_SCHEMA, relid.GetIndex()));
	int active = -1;
	for (auto &row : *state) {
		if (!row.GetValue<bool>(1)) {
			throw InvalidInputException(
			    "Compacting a table with a volatile buffer needs the READ COMMITTED isolation level");
		}
		active = row.GetValue<int64_t>(0) % 2;
	}
	if (active < 0) {
		return held_back;
	}
	auto slot_table = [&](int slot) {
		return StringUtil::Format("\"%s\".volatile_delete_%llu_%d", PGDUCKLAKE_PG_SCHEMA, relid.GetIndex(), slot);
	};
	string files;
	for (auto id : data_file_ids) {
		files += (files.empty() ? "" : ", ") + to_string(id);
	}
	files = "pg_catalog.unnest(ARRAY[" + files + "]::bigint[])";

	// clang-format off
	/* TODO: back off instead of always blocking: compact optimistically first, and lock only after losing repeatedly. */
	query(StringUtil::Format(R"(
		INSERT INTO %s
		SELECT f, 0, ''::bytea FROM %s f ORDER BY 1
		ON CONFLICT (data_file_id) DO NOTHING)",
	                         slot_table(active), files));
	// clang-format on
	auto metadata = SQLQuotedIdentifier::ToString(PgDuckLakeMetadataManager::AttachedSchema());
	/* The placeholder rows are this transaction's own and go with it; writers still wait for it to end. */
	auto result =
	    query(StringUtil::Format(R"(
		WITH locked AS (DELETE FROM %s WHERE row_count = 0 RETURNING data_file_id)
		SELECT f FROM %s f
		WHERE f NOT IN (SELECT data_file_id FROM locked)
		   OR EXISTS (SELECT 1 FROM %s z WHERE z.data_file_id = f)
		   OR NOT EXISTS (SELECT 1 FROM %s.ducklake_data_file d WHERE d.data_file_id = f AND d.end_snapshot IS NULL)
		   OR EXISTS (SELECT 1 FROM %s.ducklake_delete_file d WHERE d.data_file_id = f AND d.begin_snapshot > %llu))",
	                             slot_table(active), files, slot_table(1 - active), metadata, metadata, snapshot_id));
	for (auto &row : *result) {
		held_back.insert(row.GetValue<idx_t>(0));
	}
	return held_back;
}

namespace {

struct FlushPositionDeletesData : public TableFunctionData {
	Identifier schema;
	Identifier table;
	idx_t relid;
	int slots;
};

struct FlushPositionDeletesState : public GlobalTableFunctionState {
	bool done = false;
};

unique_ptr<FunctionData>
FlushPositionDeletesBind(ClientContext &, TableFunctionBindInput &input, vector<LogicalType> &return_types,
                         vector<Identifier> &names) {
	auto result = make_uniq<FlushPositionDeletesData>();
	result->schema = Identifier(input.inputs[0].GetValue<string>());
	result->table = Identifier(input.inputs[1].GetValue<string>());
	result->relid = input.inputs[2].GetValue<idx_t>();
	result->slots = input.inputs[3].GetValue<int32_t>();
	if (result->slots < 0 || result->slots > 3) {
		throw BinderException("slots must be between 0 and 3");
	}
	return_types.push_back(LogicalType::BIGINT);
	names.emplace_back("delete_files");
	return std::move(result);
}

unique_ptr<GlobalTableFunctionState>
FlushPositionDeletesInit(ClientContext &, TableFunctionInitInput &) {
	return make_uniq<FlushPositionDeletesState>();
}

/*
 * Unions each file's tombstones into its delete file, as DuckLake's flush of
 * inlined file deletions does, and keeps the rest of the transaction from
 * inlining what it writes.
 */
idx_t
FlushPositionDeletes(ClientContext &context, const FlushPositionDeletesData &data) {
	auto &catalog = Catalog::GetCatalog(context, Identifier(SessionCatalogName(context))).Cast<DuckLakeCatalog>();
	catalog.VerifyWritable();
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	transaction.DisableDataInlining();
	if (data.slots == 0) {
		return 0;
	}
	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, QualifiedName(catalog.GetName(), data.schema, data.table));
	auto &table = Catalog::GetEntry(context, lookup).Cast<DuckLakeTableEntry>();
	auto table_id = table.GetTableId();
	auto snapshot = transaction.GetSnapshot();
	auto &metadata_manager = transaction.GetMetadataManager();

	auto result = metadata_manager.Query(snapshot, StringUtil::Format(R"(
SELECT t.data_file_id, t.positions, data.path, data.path_is_relative,
       del.delete_file_id, del.path AS del_path, del.path_is_relative AS del_path_is_relative,
       del.begin_snapshot AS del_begin_snapshot, del.encryption_key AS del_encryption_key, del.format AS del_format
FROM (%s) t
LEFT JOIN {METADATA_CATALOG}.ducklake_data_file data
    ON data.data_file_id = t.data_file_id AND data.table_id = %d AND data.end_snapshot IS NULL
LEFT JOIN {METADATA_CATALOG}.ducklake_delete_file del
    ON del.data_file_id = t.data_file_id AND del.table_id = %d
       AND del.begin_snapshot <= {SNAPSHOT_ID} AND del.end_snapshot IS NULL
	)",
	                                                                  TombstoneQuery(data.relid, data.slots),
	                                                                  table_id.index, table_id.index));
	result->ThrowIfError("Failed to read the volatile buffer's tombstones: ");

	auto &fs = FileSystem::GetFileSystem(context);
	auto &separator = catalog.Separator();
	string encryption_key;
	if (catalog.IsEncrypted()) {
		encryption_key = catalog.GenerateEncryptionKey(context);
	}
	bool use_deletion_vectors = catalog.WriteDeletionVectors(table);
	/* New deletes are dated to the expected commit snapshot; the commit rewrites the file if it differs. */
	const idx_t delete_snapshot = snapshot.snapshot_id + 1;

	vector<DuckLakeDeleteFile> delete_files;
	for (auto &row : *result) {
		auto file_id = row.GetValue<idx_t>(0);
		if (row.IsNull(2)) {
			throw InvalidInputException(
			    "Data file %llu of table \"%s\" has tombstones but is no longer part of the table", file_id,
			    table.name.GetIdentifierName());
		}
		auto file_path = DuckLakeMetadataManager::FromRelativePath(
		    DuckLakePath {row.GetValue<string>(2), row.GetValue<bool>(3)}, table.DataPath(), separator);

		/* A row keeps the snapshot of its first delete: the set orders by position alone. */
		set<PositionWithSnapshot> deletions;
		bool has_delete_file = !row.IsNull(4);
		string delete_path;
		if (has_delete_file) {
			delete_path = DuckLakeMetadataManager::FromRelativePath(
			    DuckLakePath {row.GetValue<string>(5), row.GetValue<bool>(6)}, table.DataPath(), separator);
			DuckLakeFileData delete_file_data;
			delete_file_data.path = delete_path;
			ReadEncryptionKey(row, 8, delete_file_data.encryption_key);
			if (!row.IsNull(9)) {
				delete_file_data.format = DeleteFileFormatFromString(row.GetValue<string>(9));
			}
			MergeDeletesWithSnapshots(DuckLakeDeleteFilter::ScanDeleteFile(context, delete_file_data),
			                          row.GetValue<idx_t>(7), deletions);
		}
		auto bitmap = StringValue::Get(row.GetBaseValue(1));
		for (auto position : DuckLakePositionBitmap::Positions(const_data_ptr_cast(bitmap.data()), bitmap.size())) {
			deletions.insert({NumericCast<int64_t>(position), NumericCast<int64_t>(delete_snapshot)});
		}

		WriteDeleteFileWithSnapshotsInput file_input {context,
		                                              transaction,
		                                              fs,
		                                              table.DataPath(),
		                                              encryption_key,
		                                              file_path,
		                                              std::move(deletions),
		                                              DeleteFileSource::REGULAR};
		auto delete_file = DuckLakeDeleteFileWriter::Write(context, file_input, use_deletion_vectors);
		delete_file.data_file_id = DataFileIndex(file_id);
		delete_file.max_snapshot = delete_snapshot;
		if (has_delete_file) {
			delete_file.overwrites_existing_delete = true;
			delete_file.overwritten_delete_file.delete_file_id = DataFileIndex(row.GetValue<idx_t>(4));
			delete_file.overwritten_delete_file.path = delete_path;
		}
		delete_files.push_back(std::move(delete_file));
	}
	auto count = delete_files.size();
	transaction.AddDeletes(table_id, std::move(delete_files));
	return count;
}

void
FlushPositionDeletesFunction(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<FlushPositionDeletesState>();
	if (state.done) {
		return;
	}
	state.done = true;
	auto count = FlushPositionDeletes(context, input.bind_data->Cast<FlushPositionDeletesData>());
	output.data[0].SetValue(0, Value::BIGINT(NumericCast<int64_t>(count)));
	output.SetChildCardinality(1);
}

} // namespace

void
RegisterVolatileDeleteFunctions(ExtensionLoader &loader) {
	loader.RegisterFunction(
	    TableFunction("pgducklake_flush_position_deletes",
	                  {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::UBIGINT, LogicalType::INTEGER},
	                  FlushPositionDeletesFunction, FlushPositionDeletesBind, FlushPositionDeletesInit));
}

} // namespace pgducklake
