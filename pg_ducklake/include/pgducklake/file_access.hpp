#pragma once
/*
 * Server files and the shared DuckDB worker (see docs/access_control.md,
 * "Server files"). The worker's local file system lets a statement touch a
 * file outside the allowed directories only if the role that dispatched it has
 * pg_read_server_files (to read) or pg_write_server_files (to write).
 */

#include "duckdb.hpp"

#include <string>

namespace pgducklake {

constexpr uint32_t FILE_ACCESS_READ = 1;
constexpr uint32_t FILE_ACCESS_WRITE = 2;
constexpr uint32_t FILE_ACCESS_ALL = FILE_ACCESS_READ | FILE_ACCESS_WRITE;

// Backend: the FILE_ACCESS_* of the current role, sent to the worker with each statement.
uint32_t RoleFileAccess();
// Backend: a statement of the extension itself, on a path that was checked, runs with FILE_ACCESS_ALL.
struct TrustedFileAccess {
	TrustedFileAccess();
	~TrustedFileAccess();
	TrustedFileAccess(const TrustedFileAccess &) = delete;
	TrustedFileAccess &operator=(const TrustedFileAccess &) = delete;
};

// A local path outside the allowed directories.
bool IsRestrictedPath(const std::string &path);
// Backend: ERROR unless `path` is unrestricted or the current role has `access` (one FILE_ACCESS_* bit);
// `action` completes "permission denied to ...".
void CheckPathAccess(const std::string &path, uint32_t access, const char *action);
// Backend: the table path statements sent to the worker carry; ERROR (`check`) or empty if the role may not use it.
std::string PermittedTablePath(bool check);

// Why `value` cannot be ducklake.allowed_directories; empty if it can.
std::string CheckAllowedDirectories(const char *value);
// Reads ducklake.allowed_directories; in the worker, on its main thread only.
void SyncAllowedDirectories();

// Worker: the engine's local file system.
duckdb::unique_ptr<duckdb::FileSystem> CreateWorkerFileSystem();
// Worker: the engine is configured; from now on its own file access is confined to its directories.
void WorkerEngineStarted(duckdb::DatabaseInstance &db);
// Worker: throws unless a session with `access` may ATTACH `path` (`has_path`: it is a constant).
void AuthorizeAttach(uint32_t access, bool has_path, const std::string &path);
// Worker: throws unless `access` covers `required`.
void RequireSessionFileAccess(uint32_t access, uint32_t required);

} // namespace pgducklake
