#include "pgducklake/constants.hpp"
#include "pgducklake/worker/duckdb_manager.hpp"
#include "pgducklake/worker/ducklake_worker.hpp"
#include "pgducklake/worker/file_access.hpp"
#include "pgducklake/guc.hpp"

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <string>
#include <unordered_set>
#include <vector>

#include "pgducklake/pg/error_data.hpp"
#include "pgducklake/worker/duckdb_worker.hpp"

#include <duckdb/common/file_opener.hpp>
#include <duckdb/common/local_file_system.hpp>
#include <duckdb/common/memory_mapped_file.hpp>
#include <duckdb/common/multi_file/multi_file_list.hpp>
#include <duckdb/common/string_util.hpp>
#include <duckdb/main/extension_helper.hpp>
#include <duckdb/main/secret/secret_manager.hpp>
#include <duckdb/storage/buffer_manager.hpp>

extern "C" {
#include "postgres.h"

#include "access/table.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "catalog/namespace.h"
#include "catalog/pg_authid.h"
#include "executor/tuptable.h"
#include "miscadmin.h"
#include "storage/lmgr.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/lsyscache.h"
#include "utils/snapmgr.h"
}

namespace pgducklake {

namespace {

// Never destroyed: DuckDB threads still use files while the worker process exits.
std::mutex &g_directories_mutex = *new std::mutex;
// Canonical. Every role may read and write below the allowed ones; the engine's
// own (temporary files, extensions, persistent secrets) are for the engine.
std::vector<std::string> &g_allowed_directories = *new std::vector<std::string>;
// <data directory>/pg_ducklake, the data path of catalogs created before each database had its own
// directory below it; allowed, but for the directories of other databases, while this catalog uses it.
std::string &g_shared_root = *new std::string;
bool g_shared_root_allowed = false;
// The name of this database's directory below the shared root: its oid.
std::string &g_database_directory = *new std::string;
std::vector<std::string> &g_engine_directories = *new std::vector<std::string>;
// Database files a session was allowed to ATTACH; the engine opens them outside any session.
std::unordered_set<std::string> &g_database_files = *new std::unordered_set<std::string>;
std::atomic<bool> g_engine_started {false};

// Absolute, without "." and "..", symbolic links resolved as far as the path exists.
std::string
Canonical(const std::string &path) {
	std::error_code error;
	auto absolute = std::filesystem::absolute(std::filesystem::path(path), error);
	if (error) {
		absolute = std::filesystem::path(path);
	}
	auto canonical = std::filesystem::weakly_canonical(absolute, error);
	if (error) {
		canonical = absolute.lexically_normal();
	}
	auto text = canonical.string();
	while (text.size() > 1 && text.back() == '/') {
		text.pop_back();
	}
	return text;
}

bool
Within(const std::string &path, const std::string &directory) {
	if (directory == "/") {
		return true;
	}
	return path.compare(0, directory.size(), directory) == 0 &&
	       (path.size() == directory.size() || path[directory.size()] == '/');
}

// The database whose directory below the shared root `canonical` is in; empty if it is in none.
std::string
DatabaseDirectoryOf(const std::string &canonical, const std::string &shared_root) {
	if (!Within(canonical, shared_root) || canonical.size() == shared_root.size()) {
		return "";
	}
	auto start = shared_root.size() + 1;
	auto name = canonical.substr(start, canonical.find('/', start) - start);
	bool is_oid = !name.empty() && name.find_first_not_of("0123456789") == std::string::npos;
	return is_oid ? name : "";
}

// `leads_there`: the directories above an allowed one count too (they may be probed and created).
bool
WithinAllowedDirectories(const std::string &canonical, bool leads_there = false) {
	std::lock_guard<std::mutex> lock(g_directories_mutex);
	for (auto &directory : g_allowed_directories) {
		if (Within(canonical, directory) || (leads_there && Within(directory, canonical))) {
			return true;
		}
	}
	return g_shared_root_allowed && Within(canonical, g_shared_root) &&
	       DatabaseDirectoryOf(canonical, g_shared_root).empty();
}

// The data path the catalog of this database has stored; empty without a catalog. `known` is false if
// it could not be read now.
std::string
StoredDataPath(bool &known) {
	known = false;
	if (!IsTransactionState()) {
		return "";
	}
	known = true;
	Oid schema = get_namespace_oid(PGDUCKLAKE_PG_SCHEMA, true);
	Oid table = OidIsValid(schema) ? get_relname_relid("ducklake_metadata", schema) : InvalidOid;
	if (!OidIsValid(table)) {
		return "";
	}
	// Never waits: the holder of a lock on the table may be waiting for this process.
	if (!ConditionalLockRelationOid(table, AccessShareLock)) {
		known = false;
		return "";
	}
	Relation rel = try_table_open(table, NoLock);
	if (!rel) {
		UnlockRelationOid(table, AccessShareLock);
		return "";
	}
	AttrNumber key_column = get_attnum(table, "key");
	AttrNumber value_column = get_attnum(table, "value");
	AttrNumber scope_column = get_attnum(table, "scope");
	if (key_column == InvalidAttrNumber || value_column == InvalidAttrNumber || scope_column == InvalidAttrNumber) {
		table_close(rel, AccessShareLock);
		return "";
	}
	char *data_path = nullptr;
	Snapshot snapshot = RegisterSnapshot(GetLatestSnapshot());
	TupleTableSlot *slot = table_slot_create(rel, NULL);
#if PG_VERSION_NUM >= 190000
	TableScanDesc scan = table_beginscan(rel, snapshot, 0, NULL, 0);
#else
	TableScanDesc scan = table_beginscan(rel, snapshot, 0, NULL);
#endif
	while (!data_path && table_scan_getnextslot(scan, ForwardScanDirection, slot)) {
		bool key_null, value_null, scope_null;
		Datum key = slot_getattr(slot, key_column, &key_null);
		Datum value = slot_getattr(slot, value_column, &value_null);
		slot_getattr(slot, scope_column, &scope_null);
		if (!key_null && !value_null && scope_null && strcmp(TextDatumGetCString(key), "data_path") == 0) {
			data_path = TextDatumGetCString(value);
		}
	}
	table_endscan(scan);
	ExecDropSingleTupleTableSlot(slot);
	UnregisterSnapshot(snapshot);
	table_close(rel, AccessShareLock);
	return data_path ? data_path : "";
}

// What the engine does outside any session.
bool
EngineMayAccess(const std::string &canonical, bool leads_there) {
	std::lock_guard<std::mutex> lock(g_directories_mutex);
	for (auto &own : g_engine_directories) {
		if (Within(canonical, own) || (leads_there && Within(own, canonical))) {
			return true;
		}
	}
	for (auto &file : g_database_files) {
		if (canonical == file || duckdb::StringUtil::StartsWith(canonical, file + ".")) {
			return true;
		}
	}
	return false;
}

std::vector<std::string>
SplitDirectories(const char *value) {
	std::vector<std::string> directories;
	for (auto &entry : duckdb::StringUtil::Split(value ? value : "", ',')) {
		duckdb::StringUtil::Trim(entry);
		if (!entry.empty()) {
			directories.push_back(entry);
		}
	}
	return directories;
}

const char *
RoleName(uint32_t access) {
	return access == FILE_ACCESS_READ ? "pg_read_server_files" : "pg_write_server_files";
}

[[noreturn]] void
ThrowDenied(uint32_t access) {
	bool reads = access == FILE_ACCESS_READ;
	pgducklake::pg::ThrowPermissionDenied(duckdb::StringUtil::Format(
	    "permission denied to %s a server file: only roles with privileges of the \"%s\" role may %s files outside "
	    "the DuckLake data directories (see \"ducklake.allowed_directories\")",
	    reads ? "read" : "write", RoleName(access), reads ? "read" : "write"));
}

class WorkerLocalFileSystem : public duckdb::LocalFileSystem {
public:
	duckdb::unique_ptr<duckdb::FileHandle>
	OpenFile(const duckdb::string &path, duckdb::FileOpenFlags flags,
	         duckdb::optional_ptr<duckdb::FileOpener> opener) override {
		Require(path, opener, AccessOf(flags));
		return LocalFileSystem::OpenFile(path, flags, opener);
	}
	duckdb::unique_ptr<duckdb::MemoryMappedFile>
	MemoryMapFile(const duckdb::OpenFileInfo &path, duckdb::FileOpenFlags flags, const duckdb::MMapOptions &options,
	              duckdb::optional_ptr<duckdb::FileOpener> opener) override {
		Require(path.path, opener, AccessOf(flags));
		return LocalFileSystem::MemoryMapFile(path, flags, options, opener);
	}
	duckdb::optional<duckdb::FileMetadata>
	GetStatsIfExists(const duckdb::OpenFileInfo &file, duckdb::optional_ptr<duckdb::FileOpener> opener) override {
		if (!Allowed(file.path, opener, FILE_ACCESS_READ)) {
			return duckdb::nullopt;
		}
		return LocalFileSystem::GetStatsIfExists(file, opener);
	}
	bool
	DirectoryExists(const duckdb::string &directory, duckdb::optional_ptr<duckdb::FileOpener> opener) override {
		return Allowed(directory, opener, FILE_ACCESS_READ, true) &&
		       LocalFileSystem::DirectoryExists(directory, opener);
	}
	void
	CreateDirectory(const duckdb::string &directory, duckdb::optional_ptr<duckdb::FileOpener> opener) override {
		Require(directory, opener, FILE_ACCESS_WRITE, true);
		LocalFileSystem::CreateDirectory(directory, opener);
	}
	bool
	CreateDirectoryExtended(const duckdb::string &directory, const duckdb::CreateDirectoryOptions &options,
	                        duckdb::optional_ptr<duckdb::FileOpener> opener) override {
		Require(directory, opener, FILE_ACCESS_WRITE, true);
		return LocalFileSystem::CreateDirectoryExtended(directory, options, opener);
	}
	void
	CreateDirectoriesRecursive(const duckdb::string &path, duckdb::optional_ptr<duckdb::FileOpener> opener) override {
		Require(path, opener, FILE_ACCESS_WRITE, true);
		LocalFileSystem::CreateDirectoriesRecursive(path, opener);
	}
	void
	RemoveDirectory(const duckdb::string &directory, duckdb::optional_ptr<duckdb::FileOpener> opener) override {
		Require(directory, opener, FILE_ACCESS_WRITE);
		LocalFileSystem::RemoveDirectory(directory, opener);
	}
	bool
	RemoveDirectoryExtended(const duckdb::string &directory, const duckdb::RemoveDirectoryOptions &options,
	                        duckdb::optional_ptr<duckdb::FileOpener> opener) override {
		Require(directory, opener, FILE_ACCESS_WRITE);
		return LocalFileSystem::RemoveDirectoryExtended(directory, options, opener);
	}
	void
	MoveFile(const duckdb::string &source, const duckdb::string &target,
	         duckdb::optional_ptr<duckdb::FileOpener> opener) override {
		Require(source, opener, FILE_ACCESS_WRITE);
		Require(target, opener, FILE_ACCESS_WRITE);
		LocalFileSystem::MoveFile(source, target, opener);
	}
	bool
	FileExists(const duckdb::string &filename, duckdb::optional_ptr<duckdb::FileOpener> opener) override {
		return Allowed(filename, opener, FILE_ACCESS_READ) && LocalFileSystem::FileExists(filename, opener);
	}
	bool
	IsPipe(const duckdb::string &filename, duckdb::optional_ptr<duckdb::FileOpener> opener) override {
		return Allowed(filename, opener, FILE_ACCESS_READ) && LocalFileSystem::IsPipe(filename, opener);
	}
	void
	RemoveFile(const duckdb::string &filename, duckdb::optional_ptr<duckdb::FileOpener> opener) override {
		Require(filename, opener, FILE_ACCESS_WRITE);
		LocalFileSystem::RemoveFile(filename, opener);
	}

protected:
	bool
	ListFilesExtended(const duckdb::string &directory, const std::function<void(duckdb::OpenFileInfo &info)> &callback,
	                  duckdb::optional_ptr<duckdb::FileOpener> opener) override {
		// Without an opener this is the expansion of a glob, which GlobFilesExtended checked.
		if (opener) {
			Require(directory, opener, FILE_ACCESS_READ);
		}
		return LocalFileSystem::ListFilesExtended(directory, callback, opener);
	}
	duckdb::unique_ptr<duckdb::MultiFileList>
	GlobFilesExtended(const duckdb::string &path, const duckdb::FileGlobInput &input,
	                  duckdb::optional_ptr<duckdb::FileOpener> opener) override {
		Require(path, opener, FILE_ACCESS_READ);
		return LocalFileSystem::GlobFilesExtended(path, input, opener);
	}

private:
	static uint32_t
	AccessOf(const duckdb::FileOpenFlags &flags) {
		bool writes = flags.OpenForWriting() || flags.CreateFileIfNotExists() || flags.OverwriteExistingFile() ||
		              flags.OpenForAppending();
		return (writes ? FILE_ACCESS_WRITE : 0) | (flags.OpenForReading() || !writes ? FILE_ACCESS_READ : 0);
	}

	// The access `path` needs and its user lacks; 0 if it is allowed. `directory`: probing or creating one.
	static uint32_t
	Missing(const duckdb::string &path, duckdb::optional_ptr<duckdb::FileOpener> opener, uint32_t access,
	        bool directory, bool &in_session) {
		if (!g_engine_started) {
			return 0;
		}
		auto context = duckdb::FileOpener::TryGetClientContext(opener);
		in_session = context != nullptr;
		uint32_t missing = access & ~(context ? SessionFileAccess(*context) : 0);
		if (missing == 0) {
			return 0;
		}
		auto canonical = Canonical(duckdb::FileSystem::ExpandPath(path, opener));
		if (WithinAllowedDirectories(canonical, directory) || (!context && EngineMayAccess(canonical, directory))) {
			return 0;
		}
		return missing;
	}

	static bool
	Allowed(const duckdb::string &path, duckdb::optional_ptr<duckdb::FileOpener> opener, uint32_t access,
	        bool directory = false) {
		bool in_session;
		return Missing(path, opener, access, directory, in_session) == 0;
	}

	static void
	Require(const duckdb::string &path, duckdb::optional_ptr<duckdb::FileOpener> opener, uint32_t access,
	        bool directory = false) {
		bool in_session = false;
		uint32_t missing = Missing(path, opener, access, directory, in_session);
		if (missing == 0) {
			return;
		}
		if (!in_session) {
			pgducklake::pg::ThrowPermissionDenied(
			    "permission denied: the DuckDB engine of the shared worker cannot use a server file outside its own "
			    "directories and the DuckLake data directories");
		}
		ThrowDenied(missing & FILE_ACCESS_READ ? FILE_ACCESS_READ : FILE_ACCESS_WRITE);
	}
};

int trusted_depth = 0;

} // namespace

uint32_t
RoleFileAccess() {
	if (trusted_depth > 0) {
		return FILE_ACCESS_ALL;
	}
	Oid role = GetUserId();
	return (has_privs_of_role(role, ROLE_PG_READ_SERVER_FILES) ? FILE_ACCESS_READ : 0) |
	       (has_privs_of_role(role, ROLE_PG_WRITE_SERVER_FILES) ? FILE_ACCESS_WRITE : 0);
}

TrustedFileAccess::TrustedFileAccess() {
	trusted_depth++;
}

TrustedFileAccess::~TrustedFileAccess() {
	trusted_depth--;
}

bool
IsRestrictedPath(const std::string &path) {
	if (duckdb::FileSystem::IsRemoteFile(path)) {
		return false;
	}
	if (!pgducklake::InDuckdbWorker()) {
		SyncAllowedDirectories();
	}
	return !WithinAllowedDirectories(Canonical(duckdb::FileSystem::ExpandPath(path, nullptr)));
}

void
CheckPathAccess(const std::string &path, uint32_t access, const char *action) {
	if (!IsRestrictedPath(path) || (RoleFileAccess() & access)) {
		return;
	}
	bool reads = access == FILE_ACCESS_READ;
	ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE), errmsg("permission denied to %s", action),
	                errdetail("Only roles with privileges of the \"%s\" role may %s files outside the DuckLake data "
	                          "directories.",
	                          RoleName(access), reads ? "read" : "write"),
	                errhint("A superuser can add a directory to \"ducklake.allowed_directories\".")));
}

std::string
PermittedTablePath(bool check) {
	auto path = DuckDBManager::DesiredTablePath();
	if (path.empty()) {
		return path;
	}
	if (check) {
		CheckPathAccess(path, FILE_ACCESS_WRITE, "store table data in a server directory");
		return path;
	}
	return !IsRestrictedPath(path) || (RoleFileAccess() & FILE_ACCESS_WRITE) ? path : "";
}

std::string
CheckAllowedDirectories(const char *value) {
	for (auto &directory : SplitDirectories(value)) {
		if (directory[0] != '/') {
			return "\"" + directory + "\" is not an absolute path";
		}
	}
	return "";
}

std::string
DatabaseDataDirectory() {
	return duckdb::StringUtil::Format("%s/pg_ducklake/%u", DataDir, MyDatabaseId);
}

void
SyncAllowedDirectories() {
	std::vector<std::string> directories;
	directories.push_back(Canonical(DatabaseDataDirectory()));
	for (auto &directory : SplitDirectories(allowed_directories)) {
		directories.push_back(Canonical(directory));
	}
	auto shared_root = Canonical(std::string(DataDir) + "/pg_ducklake");
	bool known;
	auto data_path = StoredDataPath(known);
	bool uses_shared_root = !data_path.empty() && !duckdb::FileSystem::IsRemoteFile(data_path) &&
	                        Canonical(duckdb::FileSystem::ExpandPath(data_path, nullptr)) == shared_root;
	std::lock_guard<std::mutex> lock(g_directories_mutex);
	g_allowed_directories = std::move(directories);
	g_shared_root = shared_root;
	g_database_directory = std::to_string(MyDatabaseId);
	if (known) {
		g_shared_root_allowed = uses_shared_root;
	}
}

static const char *const DATA_PATH_USER_PREFIX = "pg_ducklake_user.";

void
RegisterDataPathUser(const std::string &data_path) {
	if (data_path.empty() || duckdb::FileSystem::IsRemoteFile(data_path)) {
		return;
	}
	SyncAllowedDirectories();
	auto canonical = Canonical(duckdb::FileSystem::ExpandPath(data_path, nullptr));
	auto shared_root = Canonical(std::string(DataDir) + "/pg_ducklake");
	auto own = std::to_string(MyDatabaseId);
	// Its own directory needs no mark, and every database may use the shared root anyway.
	if (Within(shared_root, canonical) || DatabaseDirectoryOf(canonical, shared_root) == own) {
		return;
	}
	// Only where every role of the database may write.
	if (!Within(canonical, shared_root) && !WithinAllowedDirectories(canonical)) {
		return;
	}
	auto name = DATA_PATH_USER_PREFIX + own;
	std::error_code error;
	if (std::filesystem::is_directory(canonical, error)) {
		std::ofstream(canonical + "/" + name, std::ios::app);
	}
}

void
RequireExclusiveDataPath(const std::string &data_path,
                         const std::vector<std::pair<std::string, std::string>> &other_databases) {
	if (data_path.empty() || duckdb::FileSystem::IsRemoteFile(data_path)) {
		return;
	}
	auto canonical = Canonical(duckdb::FileSystem::ExpandPath(data_path, nullptr));
	std::string shared_root, own;
	{
		std::lock_guard<std::mutex> lock(g_directories_mutex);
		shared_root = g_shared_root;
		own = g_database_directory;
	}
	duckdb::vector<std::string> users;
	auto add_database = [&](const std::string &oid) {
		for (auto &database : other_databases) {
			if (database.first == oid && oid != own) {
				users.push_back("\"" + database.second + "\"");
			}
		}
	};
	if (Within(shared_root, canonical)) {
		// The shared root or a directory above it: every database may have files below.
		for (auto &database : other_databases) {
			if (database.second != "template0" && database.second != "template1") {
				users.push_back("\"" + database.second + "\"");
			}
		}
	} else {
		add_database(DatabaseDirectoryOf(canonical, shared_root));
		std::error_code error;
		for (auto &entry : std::filesystem::directory_iterator(canonical, error)) {
			auto name = entry.path().filename().string();
			if (duckdb::StringUtil::StartsWith(name, DATA_PATH_USER_PREFIX)) {
				add_database(name.substr(strlen(DATA_PATH_USER_PREFIX)));
			}
		}
	}
	if (users.empty()) {
		return;
	}
	std::sort(users.begin(), users.end());
	users.erase(std::unique(users.begin(), users.end()), users.end());
	bool several = users.size() > 1;
	if (users.size() > 3) {
		auto more = users.size() - 3;
		users.resize(3);
		users.push_back(duckdb::StringUtil::Format("%llu more", (unsigned long long)more));
	}
	pgducklake::pg::ThrowWithSqlState(
	    duckdb::ExceptionType::INVALID_INPUT, "55000",
	    duckdb::StringUtil::Format("cannot delete orphaned files below \"%s\": %s %s may store files there too, and "
	                               "files this catalog does not know cannot be told from theirs",
	                               canonical, several ? "databases" : "database",
	                               duckdb::StringUtil::Join(users, ", ")),
	    "ducklake_delete_orphaned_files(..., dry_run => true) lists the files without deleting them.");
}

duckdb::unique_ptr<duckdb::FileSystem>
CreateWorkerFileSystem() {
	return duckdb::make_uniq<WorkerLocalFileSystem>();
}

void
WorkerEngineStarted(duckdb::DatabaseInstance &db) {
	std::vector<std::string> directories;
	auto add = [&](const std::string &path) {
		if (!path.empty()) {
			directories.push_back(Canonical(duckdb::FileSystem::ExpandPath(path, nullptr)));
		}
	};
	add(duckdb::BufferManager::GetBufferManager(db).GetTemporaryDirectory());
	for (auto &directory : duckdb::ExtensionHelper::GetExtensionDirectoryPath(db, db.GetFileSystem())) {
		add(directory);
	}
	add(db.GetSecretManager().PersistentSecretPath());
	SyncAllowedDirectories();
	{
		std::lock_guard<std::mutex> lock(g_directories_mutex);
		g_engine_directories = std::move(directories);
	}
	g_engine_started = true;
}

void
RequireSessionFileAccess(uint32_t access, uint32_t required) {
	uint32_t missing = required & ~access;
	if (missing != 0) {
		ThrowDenied(missing & FILE_ACCESS_READ ? FILE_ACCESS_READ : FILE_ACCESS_WRITE);
	}
}

void
AuthorizeAttach(uint32_t access, bool has_path, const std::string &path) {
	if (!has_path) {
		RequireSessionFileAccess(access, FILE_ACCESS_ALL);
		return;
	}
	std::string target = path;
	if (duckdb::StringUtil::StartsWith(duckdb::StringUtil::Lower(target), "ducklake:")) {
		target = target.substr(strlen("ducklake:"));
	}
	if (target.empty() || target == ":memory:" ||
	    duckdb::StringUtil::StartsWith(duckdb::StringUtil::Lower(target), "postgres:") ||
	    duckdb::FileSystem::IsRemoteFile(target)) {
		return;
	}
	auto canonical = Canonical(duckdb::FileSystem::ExpandPath(target, nullptr));
	if (!WithinAllowedDirectories(canonical)) {
		RequireSessionFileAccess(access, FILE_ACCESS_ALL);
	}
	std::lock_guard<std::mutex> lock(g_directories_mutex);
	g_database_files.insert(canonical);
}

} // namespace pgducklake
