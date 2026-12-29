#include "pgducklake/duckdb_manager.hpp"
#include "pgducklake/duckdb_worker.hpp"
#include "pgducklake/file_access.hpp"
#include "pgducklake/guc.hpp"

#include <atomic>
#include <filesystem>
#include <mutex>
#include <string>
#include <unordered_set>
#include <vector>

#include "pgddb/pg/error_data.hpp"
#include "pgddb/worker/duckdb_worker.hpp"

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

#include "catalog/pg_authid.h"
#include "miscadmin.h"
#include "utils/acl.h"
}

namespace pgducklake {

namespace {

// Never destroyed: DuckDB threads still use files while the worker process exits.
std::mutex &g_directories_mutex = *new std::mutex;
// Canonical. Every role may read and write below the allowed ones; the engine's
// own (temporary files, extensions, persistent secrets) are for the engine.
std::vector<std::string> &g_allowed_directories = *new std::vector<std::string>;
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

// `leads_there`: the directories above an allowed one count too (they may be probed and created).
bool
WithinAllowedDirectories(const std::string &canonical, bool leads_there = false) {
	std::lock_guard<std::mutex> lock(g_directories_mutex);
	for (auto &directory : g_allowed_directories) {
		if (Within(canonical, directory) || (leads_there && Within(directory, canonical))) {
			return true;
		}
	}
	return false;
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
	pgddb::pg::ThrowPermissionDenied(duckdb::StringUtil::Format(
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
			pgddb::pg::ThrowPermissionDenied(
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
	if (!pgddb::InDuckdbWorker()) {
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

void
SyncAllowedDirectories() {
	std::vector<std::string> directories;
	directories.push_back(Canonical(std::string(DataDir) + "/pg_ducklake"));
	for (auto &directory : SplitDirectories(allowed_directories)) {
		directories.push_back(Canonical(directory));
	}
	std::lock_guard<std::mutex> lock(g_directories_mutex);
	g_allowed_directories = std::move(directories);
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
