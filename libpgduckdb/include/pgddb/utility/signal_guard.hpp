#pragma once

#include <signal.h>

namespace pgddb {

class ThreadSignalBlockGuard {
public:
	ThreadSignalBlockGuard(const ThreadSignalBlockGuard &) = delete;
	ThreadSignalBlockGuard(ThreadSignalBlockGuard &&) = delete;
	ThreadSignalBlockGuard &operator=(const ThreadSignalBlockGuard &) = delete;
	ThreadSignalBlockGuard &operator=(ThreadSignalBlockGuard &&) = delete;

	explicit ThreadSignalBlockGuard();
	~ThreadSignalBlockGuard();
	void unblock();

private:
	bool _blocked;
	sigset_t _saved_set;
};

/*
 * Postgres saves and restores the signal mask with sigprocmask() (e.g. dsm_impl_posix_resize()), which on macOS
 * applies to every thread. Run from a DuckDB thread, which blocks all signals, the restore blocks them on the main
 * thread too, and the backend then waits forever for e.g. its parallel workers. This guard gives the calling
 * DuckDB thread the regular backend mask for the duration of a Postgres call. No-op off macOS and on the main thread.
 */
class ThreadSignalUnblockGuard {
public:
	ThreadSignalUnblockGuard(const ThreadSignalUnblockGuard &) = delete;
	ThreadSignalUnblockGuard(ThreadSignalUnblockGuard &&) = delete;
	ThreadSignalUnblockGuard &operator=(const ThreadSignalUnblockGuard &) = delete;
	ThreadSignalUnblockGuard &operator=(ThreadSignalUnblockGuard &&) = delete;

	explicit ThreadSignalUnblockGuard();
	~ThreadSignalUnblockGuard();
	// Restores the regular backend mask on the main thread. Only has an effect on macOS.
	static void UnblockMainThread();

private:
	bool _changed;
	sigset_t _saved_set;
};

} // namespace pgddb
