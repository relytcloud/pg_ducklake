#include "pgducklake/pg/guards.hpp"

extern "C" {
#include "postgres.h"
#include "access/detoast.h"
}

#include "pgducklake/types/detoast.hpp"

namespace pgducklake {

// The result is palloc'd in the current memory context when *should_free is set.
Datum
DetoastPostgresDatum(struct varlena *attr, bool *should_free) {
	struct varlena *detoasted = PostgresFunctionGuard(detoast_attr, attr);
	*should_free = detoasted != attr;
	return PointerGetDatum(detoasted);
}

} // namespace pgducklake
