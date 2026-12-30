#pragma once

#include <mutex>

namespace pgddb {

// Serializes PostgreSQL calls across the threads of a process; PostgresFunctionGuard and pd_log take it.
struct GlobalProcessLock {
public:
	static std::recursive_mutex &
	GetLock() {
		static std::recursive_mutex lock;
		return lock;
	}
};

} // namespace pgddb
