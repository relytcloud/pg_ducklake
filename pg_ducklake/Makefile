ROOT_DIR := $(abspath $(CURDIR)/..)
EXTENSION_CONFIGS := $(CURDIR)/pg_ducklake_extensions.cmake
EXTENSION_BUNDLE_EXCLUDE := ducklake postgres_scanner
# vcpkg's static libpq comes with PostgreSQL's frontend libpgcommon/libpgport,
# which define palloc/pfree & co. In the bundle they would capture this
# extension's own calls to the backend functions of the same name.
VCPKG_BUNDLE_EXCLUDE := libpq.a libpgcommon*.a libpgport*.a libecpg*.a libpgtypes.a
include $(ROOT_DIR)/Makefile

MODULE_big = pg_ducklake
EXTENSION = pg_ducklake
DATA = pg_ducklake.control $(wildcard sql/pg_ducklake--*.sql)

SRCS = $(wildcard src/*.cpp src/*/*.cpp src/*/*/*.cpp)
OBJS = $(SRCS:.cpp=.o)
C_SRCS = $(wildcard src/*.c src/*/*.c src/*/*/*.c)
OBJS += $(C_SRCS:.c=.o)

# Vendored ducklake: pristine community submodule + ordered patches
# (third_party/ducklake-NNN-*.patch) applied at build time, stamp-guarded.
DUCKLAKE_DIR := $(CURDIR)/third_party/ducklake
DUCKLAKE_PATCHES := $(sort $(wildcard $(CURDIR)/third_party/ducklake-*.patch))
DUCKLAKE_STAMP := $(DUCKLAKE_DIR)/.patched
DUCKLAKE_SUBMODULE_HEAD := $(ROOT_DIR)/.git/modules/pg_ducklake/third_party/ducklake/HEAD
DUCKLAKE_INCLUDE = -I$(DUCKLAKE_DIR)/src/include

override PG_CPPFLAGS += -Iinclude $(DUCKDB_INCLUDE) $(DUCKLAKE_INCLUDE) -isystem $(INCLUDEDIR_SERVER)
override PG_CXXFLAGS += -std=c++17 -Wno-register

DUCKLAKE_EXT_LIB := $(DUCKDB_BUILD_DIR)/extension/ducklake/libducklake_extension.a

POSTGRES_SCANNER_EXT_LIB := $(DUCKDB_BUILD_DIR)/extension/postgres_scanner/libpostgres_scanner_extension.a

# DuckLake needs CRoaring (deletion vectors) and postgres_scanner needs libpq.
# CI provides a vcpkg toolchain via VCPKG_TOOLCHAIN_PATH, with vcpkg.json here
# as the manifest; without one (local macOS) find_package falls back to homebrew.
ifneq ($(VCPKG_TOOLCHAIN_PATH),)
DUCKDB_EXTRA_CMAKE_VARS += -DCMAKE_TOOLCHAIN_FILE='$(VCPKG_TOOLCHAIN_PATH)' -DVCPKG_BUILD=1
DUCKDB_EXTRA_CMAKE_VARS += -DVCPKG_MANIFEST_DIR='$(CURDIR)'
ifneq ($(VCPKG_TARGET_TRIPLET),)
DUCKDB_EXTRA_CMAKE_VARS += -DVCPKG_TARGET_TRIPLET='$(VCPKG_TARGET_TRIPLET)'
endif
# vcpkg manifest mode installs static deps under the duckdb build dir.
ROARING_LIB_DIR := $(DUCKDB_BUILD_DIR)/vcpkg_installed/$(VCPKG_TARGET_TRIPLET)/lib
endif

ifneq ($(ROARING_LIB_DIR),)
POSTGRES_SCANNER_LINK_LIB := $(DUCKDB_BUILD_DIR)/libpostgres_scanner_with_libpq.a
else
POSTGRES_SCANNER_LINK_LIB := $(POSTGRES_SCANNER_EXT_LIB)
endif

# postgres_scanner needs libpq >= 18 (OAuth hooks), whatever the target
# PostgreSQL version. With vcpkg it is a static archive that lands in the
# bundle; without one (local macOS) point LIBPQ_ROOT at an install, by default
# homebrew's libpq.
ifeq ($(VCPKG_TOOLCHAIN_PATH),)
LIBPQ_ROOT ?= $(shell brew --prefix libpq 2>/dev/null)
ifneq ($(LIBPQ_ROOT),)
DUCKDB_EXTRA_CMAKE_VARS += -DPostgreSQL_ROOT='$(LIBPQ_ROOT)'
endif
endif

PG_DUCKLAKE_LINK_FLAGS = $(FULL_DUCKDB_LIB)
ifeq ($(shell uname -s),Darwin)
	PG_DUCKLAKE_LINK_FLAGS += -Wl,-force_load,$(DUCKLAKE_EXT_LIB)
	PG_DUCKLAKE_LINK_FLAGS += -Wl,-force_load,$(POSTGRES_SCANNER_EXT_LIB)
else
	PG_DUCKLAKE_LINK_FLAGS += -Wl,--whole-archive $(DUCKLAKE_EXT_LIB) $(POSTGRES_SCANNER_LINK_LIB) -Wl,--no-whole-archive
endif
ifneq ($(ROARING_LIB_DIR),)
	# The static libpq was built against vcpkg's OpenSSL and zlib; resolve it
	# against those rather than mixing in the system libraries.
	PG_DUCKLAKE_LINK_FLAGS += $(ROARING_LIB_DIR)/libssl.a $(ROARING_LIB_DIR)/libcrypto.a $(ROARING_LIB_DIR)/libz.a
endif
# -lroaring must come AFTER the whole-archive'd extension archives: GNU ld
# resolves static archives in a single left-to-right pass.
PG_DUCKLAKE_LINK_FLAGS += -lssl -lcrypto -lstdc++ -llz4
ifneq ($(ROARING_LIB_DIR),)
	# Link the vcpkg static archive by exact path: the pgxs -L/usr/lib prefix
	# otherwise wins the search order and binds -lroaring to the ancient system
	# libroaring.so (0.2.66), which lacks symbols like roaring_free.
	PG_DUCKLAKE_LINK_FLAGS += $(ROARING_LIB_DIR)/libroaring.a
else
	PG_DUCKLAKE_LINK_FLAGS += -lroaring
endif
ifneq ($(LIBPQ_ROOT),)
	# By path: -lpq would bind to the target PostgreSQL's own, possibly older, libpq.
	PG_DUCKLAKE_LINK_FLAGS += $(firstword $(wildcard $(LIBPQ_ROOT)/lib/libpq.dylib $(LIBPQ_ROOT)/lib/libpq.so))
endif
ifneq ($(shell uname -s),Darwin)
	PG_DUCKLAKE_LINK_FLAGS += -Wl,--exclude-libs,ALL
# Bind this .so's own symbols locally, not to a same-named copy in another loaded extension.
	PG_DUCKLAKE_LINK_FLAGS += -Wl,-Bsymbolic
# Loadable DuckDB extensions export their own classes; another loaded DuckDB must not interpose them.
	PG_DUCKLAKE_LINK_FLAGS += -Wl,--wrap=dlopen
endif

SHLIB_LINK += $(PG_DUCKLAKE_LINK_FLAGS)

# `make clean` drops the patch stamp so the next build re-applies onto a fresh submodule reset.
EXTRA_CLEAN += $(DUCKLAKE_STAMP)

include $(ROOT_DIR)/Makefile.pgxs

# Non-recursive init: ducklake's inner submodules are only for its own CI.
$(DUCKLAKE_SUBMODULE_HEAD):
	git -C $(ROOT_DIR) submodule update --init pg_ducklake/third_party/ducklake

# Apply patches onto the pristine submodule; reset first so editing a patch
# re-applies from a clean base. The working tree is intentionally left dirty.
$(DUCKLAKE_STAMP): $(DUCKLAKE_PATCHES) $(DUCKLAKE_SUBMODULE_HEAD)
	git -C $(DUCKLAKE_DIR) checkout -q .
	git -C $(DUCKLAKE_DIR) clean -fdq src
	@for p in $(DUCKLAKE_PATCHES); do \
		echo "  ducklake patch: $$(basename $$p)"; \
		git -C $(DUCKLAKE_DIR) apply -p1 --whitespace=nowarn $$p || exit 1; \
	done
	touch $@

# Extension .o files and the duckdb build both consume patched ducklake source.
$(OBJS): $(REPO_DIR)/.git/modules/duckdb/HEAD $(DUCKLAKE_STAMP)
$(FULL_DUCKDB_LIB): $(DUCKLAKE_STAMP)

ifneq ($(ROARING_LIB_DIR),)
# postgres_scanner pre-linked with the static libpq, whose symbols (including
# the frontend palloc/pfree it carries) are then made local to that object.
LIBPQ_ARCHIVES = $(ROARING_LIB_DIR)/libpq.a $(ROARING_LIB_DIR)/libpgcommon.a $(ROARING_LIB_DIR)/libpgport.a
$(POSTGRES_SCANNER_LINK_LIB): $(POSTGRES_SCANNER_EXT_LIB)
	$(CC) -r -nostdlib -o $(@:.a=.o) -Wl,--whole-archive $< -Wl,--no-whole-archive $(LIBPQ_ARCHIVES)
	nm -g --defined-only $(LIBPQ_ARCHIVES) | awk 'NF == 3 {print $$3}' | sort -u > $(@:.a=.syms)
	objcopy --localize-symbols=$(@:.a=.syms) $(@:.a=.o)
	@if nm -g --defined-only $(@:.a=.o) | grep -qwE 'palloc|pfree'; then \
		echo "postgres_scanner exports PostgreSQL frontend allocators"; exit 1; fi
	rm -f $@
	$(AR) cr $@ $(@:.a=.o)

$(shlib): $(POSTGRES_SCANNER_LINK_LIB)
endif

# Both archives are side effects of the duckdb cmake build; declaring that lets
# a clean build make duckdb first, and listing them as $(shlib) prereqs relinks
# the dylib when only the vendored ducklake source changed.
$(DUCKLAKE_EXT_LIB) $(POSTGRES_SCANNER_EXT_LIB): $(FULL_DUCKDB_LIB)

$(shlib): $(FULL_DUCKDB_LIB) $(DUCKLAKE_EXT_LIB) $(POSTGRES_SCANNER_EXT_LIB) $(OBJS)

FORMAT_FILES = $(shell find src/ include/ \( -name '*.cpp' -o -name '*.hpp' -o -name '*.h' \) -not -path '*/vendor/*')

.PHONY: format check-format check-regression clean-regression check-isolation clean-isolation check-e2e clean-all

format:
	clang-format -i $(FORMAT_FILES)

check-format:
	clang-format --dry-run -Werror $(FORMAT_FILES)

# Writes compile_commands.json at the repo root from a dry run; compiles nothing.
.PHONY: clangd
clangd:
	@$(MAKE) --no-print-directory -n -B $(OBJS) | awk -v dir="$(CURDIR)" ' \
		BEGIN { print "[" } \
		/ -c -o [^ ]+\.o [^ ]+\.(cpp|c)( |$$)/ { \
			cmd = $$0; gsub(/\\/, "\\\\", cmd); gsub(/"/, "\\\"", cmd); \
			for (i = 1; i < NF; i++) if ($$i == "-o") src = $$(i + 2); \
			printf "%s  {\"directory\": \"%s\", \"file\": \"%s\", \"command\": \"%s\"}", sep, dir, src, cmd; \
			sep = ",\n" \
		} \
		END { print "\n]" }' > $(ROOT_DIR)/compile_commands.json
	@echo "wrote $(ROOT_DIR)/compile_commands.json"

installcheck: all install
	$(MAKE) check-regression check-isolation

check-regression:
	$(MAKE) -C test/regression check-regression

clean-regression:
	$(MAKE) -C test/regression clean-regression

check-isolation:
	$(MAKE) -C test/isolation check-isolation

# Needs `uv`; s3:// tests use dockerized RustFS and skip without docker
# (E2E_REQUIRE_S3=1 turns skips into failures).
# Usage: make check-e2e [TEST=<pytest -k expr>] [E2E_PYTEST_ARGS=...]
check-e2e: all install
	PG_CONFIG='$(PG_CONFIG)' uv run --project test/e2e -- pytest test/e2e $(if $(TEST),-k '$(TEST)') $(E2E_PYTEST_ARGS)

clean-isolation:
	$(MAKE) -C test/isolation clean-isolation

clean-all: clean clean-regression clean-isolation clean-duckdb
