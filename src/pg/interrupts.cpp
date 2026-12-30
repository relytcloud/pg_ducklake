#include "pgducklake/pg/interrupts.hpp"

extern "C" {
#include "postgres.h"

#include "miscadmin.h"
#include "storage/proc.h"
}

namespace pgducklake::pg {

bool
QueryInterruptPending(bool include_held_cancel) {
	if (InterruptHoldoffCount != 0 || CritSectionCount != 0) {
		return false;
	}
	if (ProcDiePending) {
		return true;
	}
	if (QueryCancelPending && (include_held_cancel || QueryCancelHoldoffCount == 0)) {
		return true;
	}
#if PG_VERSION_NUM >= 170000
	if (TransactionTimeoutPending && TransactionTimeout > 0) {
		return true;
	}
#endif
	return false;
}

} // namespace pgducklake::pg
