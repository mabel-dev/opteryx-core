# Modernized Makefile for Opteryx
# Use bash shell for consistency across environments
SHELL := /bin/bash

# Variables
# By default we don't force Python to run with the GIL disabled. Some Python
# builds don't support disabling the GIL and will abort at startup when the
# environment requests it (fatal error: config_read_gil). To enable running
# without the GIL you can override this like:
#
#   make PYTHON_GIL=0 <target>
#
PYTHON_GIL ?=
# Prefer python3.14 by default for consistent ABI and compiled artifacts.
# Users may override by passing PYTHON='python3.x' on the make commandline.
PYTHON ?= $(if $(PYTHON_GIL),PYTHON_GIL=$(PYTHON_GIL)) python3.14
UV := $(PYTHON) -m uv
PIP := $(UV) pip
PYTEST := $(PYTHON) -m pytest
COVERAGE := $(PYTHON) -m coverage

# Allocator preload for the benchmark targets (clickbench / tpch / b). The engine
# makes large per-query allocations that fragment the system allocator, so RSS
# climbs across queries (and OOMs on Linux prod). Preload a fragmentation-aware
# allocator so local/CI benchmarks match production behaviour. Platform-split:
#   Linux → vendored mimalloc via LD_PRELOAD (draken.preload_library_path()).
#   macOS → no preload: the system allocator. MEASURED 2026-10-09 (M5, full
#           ClickBench, 6 interleaved rounds): system malloc 0.921x jemalloc,
#           faster in 6/6 rounds. mimalloc via DYLD_INSERT_LIBRARIES is invalid on
#           macOS (system libraries free its pointers at thread exit → SIGTRAP).
#           ⛔ Any future DYLD_* preload must exec the REAL interpreter
#           (sys.executable), not a pyenv shim: the shim is a bash script and SIP
#           strips DYLD_* when launching /bin/bash, so the jemalloc preload this
#           replaced never reached the engine through `make`.
ifeq ($(shell uname),Darwin)
  BENCH_PRELOAD :=
else
  # PURGE_DELAY=1000, not 100: 100 measured ~10% slower on the full ClickBench hot
  # suite (x86, 2026-08-14); dev/ab_bench.py uses 1000 for the same reason.
  BENCH_PRELOAD = LD_PRELOAD=$(shell $(PYTHON) -c 'import draken; print(draken.preload_library_path() or "")' 2>/dev/null) MIMALLOC_PURGE_DELAY=1000
endif
# Benchmarks run with spill OFF, as the official ClickBench setup does: the repo .env
# sets KVSTORE_LOCATION, which arms MorselBuffer spill at 512 MB (CB Q28 0.33 -> 1.6 s,
# Q43 1.0 -> 2.4 s). The empty value wins because opteryx loads .env without override.
BENCH_ENV = $(BENCH_PRELOAD) KVSTORE_LOCATION=
MYPY := $(PYTHON) -m mypy

# Parallel job count for compilation
JOBS := $(shell nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo 4)

# Directories
SRC_DIR := opteryx
TEST_DIR := tests
BUILD_DIR := build
DIST_DIR := dist

# Colors for output (using echo -e for proper ANSI handling)
define print_green
	@echo -e "\033[0;32m$(1)\033[0m"
endef

define print_blue
	@echo -e "\033[0;34m$(1)\033[0m"
endef

define print_yellow
	@echo -e "\033[1;33m$(1)\033[0m"
endef

define print_red
	@echo -e "\033[0;31m$(1)\033[0m"
endef

.PHONY: help lint format check test test-battery coverage mypy compile compile-quick draken clean distclean update dev-install all check-python dt rt st nt ct ci et q ft wide rugo-floor reference function-costs publish-reference page-index-test err-latch-test worker-exception-test pipeline-latch-test bench-is-null carchar-contest-check carchar-contest-build carchar-set-test

# Default target
.DEFAULT_GOAL := help

# === REFERENCE CATALOGS ===

reference: check-python ## Regenerate all reference catalogs (JSON + catalog Python files)
	$(call print_blue,"Regenerating reference catalogs...")
	@$(PYTHON) dev/generate_reference.py

# Calibration target (like clickbench-duckdb / tpch-bench-duckdb): re-runs a
# benchmark to regenerate stored numbers. Deliberately OUTSIDE `reference` and the
# pre-commit hook — it is slow and machine-dependent. It measures each function
# kernel's marginal per-row cost through the real bytecode evaluator, writes the
# results into the registrars, recompiles so the catalog carries them, then
# regenerates `reference` (function_signatures.json embeds cost_us_per_million).
# Override the sweep with COST_ARGS, e.g. COST_ARGS="--budget 0.3 --reps 5".
function-costs: check-python ## Re-measure function execution costs and bake them into the catalog + reference (slow)
	$(call print_blue,Sweeping function execution costs (subprocess-isolated; a few minutes)...)
	@$(PYTHON) dev/sweep_function_costs.py --output dev/function_costs.json $(COST_ARGS)
	$(call print_blue,Writing measured costs into the registrars...)
	@$(PYTHON) dev/import_function_costs.py dev/function_costs.json --apply
	$(call print_blue,Recompiling so the catalog carries the refreshed costs...)

# === REFERENCE FAN-OUT ===

# The sibling checkouts that vendor the catalogs. Override to point at a
# different tree, e.g. make publish-reference DOCS_REPO=~/src/docs.opteryx
DOCS_REPO  ?= ../docs.opteryx
WEB_REPO   ?= ../web.opteryx
AGENT_REPO ?= ../agent.opteryx

# reference/*.json is the source of truth for the engine's SQL surface, and
# three services vendor generated copies of it: the docs site's reference pages,
# the query editor's autocomplete config, and the chat agent's SQL brief. Each
# has its own generator that reads THIS repo off disk, so a dialect change only
# reaches them when someone runs all three.
#
# This target is that someone. It cannot be a pre-commit hook in the consuming
# repos: the staleness event happens HERE, and a hook over there only fires when
# that repo happens to be committed to for unrelated reasons - a repo nobody
# touches for a month serves month-old syntax with nothing failing to say so.
#
# Nothing is committed downstream. Each repo is left with a working-tree diff to
# read and commit, because what the docs and the editor publish is a review
# surface, not a build artifact.
#
# A missing sibling is a hard failure, not a skip. A silently skipped repo is
# precisely the drift this target exists to stop, and it would report success.
publish-reference: reference ## Regenerate the catalogs, then push them into docs/web/agent
	@for repo in "$(DOCS_REPO)" "$(WEB_REPO)" "$(AGENT_REPO)"; do \
		if [ ! -d "$$repo" ]; then \
			echo "ERROR: $$repo is not checked out - cannot publish to it." >&2; \
			echo "Check it out alongside this repo, or point at it: make publish-reference DOCS_REPO=... WEB_REPO=... AGENT_REPO=..." >&2; \
			exit 1; \
		fi; \
	done
	$(call print_blue,"docs.opteryx: definitions + reference pages...")
	@$(MAKE) -C $(DOCS_REPO) sql-docs
	$(call print_blue,"web.opteryx: editor signatures + grammar + operators...")
	@$(MAKE) -C $(WEB_REPO) sql-signatures
	$(call print_blue,"agent.opteryx: SQL brief + lookup catalog...")
	@$(MAKE) -C $(AGENT_REPO) sql-reference
	$(call print_yellow,"Published. Three working trees now carry diffs - review and commit each.")

# === LINTING AND FORMATTING ===

# Enforce Python 3.14 for CI and developer tools. This will abort early if the configured
# python interpreter is not 3.14; set PYTHON to override or install 3.13 via your environment.
check-python:
	@ver=`$(PYTHON) -c "import sys; print(f'{sys.version_info[0]}.{sys.version_info[1]}')" 2>/dev/null`; \
	if [ "$$ver" != "3.14" ]; then \
		echo "\nERROR: Python 3.14 is required for builds in this repository; found $$ver\n" >&2; \
		echo "Set your local Python to 3.14 (pyenv local 3.14.5) or override with: make PYTHON=python3.14 <target>" >&2; \
		exit 1; \
	fi

help: ## Show this help message
	$(call print_green,"Opteryx Development Makefile")
	$(call print_blue,"Available targets:")
	@# [a-zA-Z0-9_-]: target names with DIGITS (tpch-sf1, tpch-sf100, tpcds-001,
	@# m4-sweep) were silently absent from this listing until the character class
	@# admitted digits — the help text claimed they did not exist.
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z0-9_-]+:.*?## / {printf "  \033[1;33m%-18s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

# === LINTING AND FORMATTING ===

lint: check-python ## Run all linting tools
	$(call print_blue,"Installing linting tools...")
	@$(PIP) install --quiet --upgrade pycln isort ruff yamllint cython-lint
	$(call print_blue,"Removing whitespace in pyx files...")
	@$(PYTHON) dev/fix_cython_whitespace.py
	$(call print_blue,"Running Cython lint...")
	@cython-lint $(SRC_DIR)/compiled/**/*.pyx || true
	$(call print_blue,"Running Ruff checks...")
	@$(PYTHON) -m ruff check --fix --exit-zero
	$(call print_blue,"Cleaning unused imports...")
	@$(PYTHON) -m pycln . --extend-exclude 'third_party/usearch/fp16'
	$(call print_blue,"Sorting imports...")
	@$(PYTHON) -m isort .
	$(call print_blue,"Formatting code...")
	@$(PYTHON) -m ruff format $(SRC_DIR)
	$(call print_green,"Linting complete!")

format: ## Format code only
	$(call print_blue,"Formatting code...")
	@$(PYTHON) -m ruff format $(SRC_DIR)
	@$(PYTHON) -m isort .

check: ## Check code without fixing
	$(call print_blue,"Checking code style...")
	@$(PYTHON) -m ruff check
	@$(PYTHON) -m isort --check-only .

# === DEPENDENCIES ===

dev-install: ## Install development dependencies
	$(call print_blue,"Installing development dependencies...")
	@$(PIP) install --upgrade pip uv
	@$(PIP) install --upgrade -r tests/requirements.txt

update: ## Update all dependencies
	$(call print_blue,"Updating dependencies...")
	@$(PYTHON) -m pip install --upgrade pip uv
	@$(UV) pip install --upgrade -r tests/requirements.txt
	@$(UV) pip install --upgrade -r pyproject.toml

# === TESTING ===

test-embeddings: ## Embedding capability tests (needs onnxruntime installed --no-deps + OPTERYX_MINILM_MODEL_DIR, OPTERYX_QWEN3_MODEL_DIR, OPTERYX_QWEN3_TOKENIZER_CORPUS)
	@$(PYTEST) tests/embeddings -q -p no:cacheprovider

test: ## Run full test suite with compiled extensions
	@$(PIP) install --upgrade pytest pytest-xdist
	@clear || true
	@$(MAKE) --no-print-directory err-latch-test
	@$(MAKE) --no-print-directory worker-exception-test
	@$(MAKE) --no-print-directory pipeline-latch-test
	@MANUAL_TEST=1 VALIDATE_OPTIMIZER_PLANS=1 $(PYTEST) -n auto --color=yes



q:
	@clear || true
	@VALIDATE_OPTIMIZER_PLANS=1 $(PYTHON) tests/integration/sql_battery/test_shapes_basic.py
	@$(PYTEST) tests/unit/operators/test_native_scan_residual_gate.py -q
	@$(PYTEST) tests/integration/sql_battery/test_is_json.py -q
	@$(PYTEST) tests/integration/sql_battery/test_results_battery.py -q
	@$(PYTEST) tests/integration/test_row_identity_native_scan_local.py -q
	@$(PYTEST) tests/storage/test_mabel_connector.py -q
	@$(PYTEST) tests/unit/planner/test_plan_graph_step_kinds.py tests/unit/planner/test_fork_statements.py -q
	@$(MAKE) --no-print-directory chunk-cache-test
	@$(MAKE) --no-print-directory simd-find-test
	@$(MAKE) --no-print-directory float-text-test
	@$(MAKE) --no-print-directory gb-block-store-test
	@$(MAKE) --no-print-directory slab-pool-test
	@$(MAKE) --no-print-directory packed-codes-test
	@$(MAKE) --no-print-directory variant-encode-test
	@$(MAKE) --no-print-directory column-input-build-test
	@$(MAKE) --no-print-directory carchar-set-test
	@$(MAKE) --no-print-directory key-id128-test
	@$(MAKE) --no-print-directory pipeline-latch-test
	@$(MAKE) --no-print-directory join-row-limit-test

ft: ## Run the fork statement execution tests (CLONE/RESYNC/DETACH) — release floor, not make q
	$(call print_blue,"Running fork statement execution tests...")
	@$(PYTEST) tests/storage/test_clone_execution.py tests/storage/test_fork_maintenance_execution.py -q

# The floor at a 190-vCPU host's widths (HOST_CPU_COUNT, draken/core/host_cpus.h): the
# ClickBench c6a.metal shape, whose width-only bugs no 4-vCPU runner reaches by itself
# (66+ vCPU fetch-ahead refusal 2026-10-04; slab frontier leak + exit deadlock 2026-11-22).
# The override is PROVED first: a leg that silently ran at the runner's width would be green
# and fake. shortcut: widths only, not cores - 190 threads share the runner's CPUs, so this
# finds width bugs, never width performance, and data stays CI-sized; a volume x width bug
# (the slab leak) needs its own unit test (slab-pool-test, in make q).
wide: ## Release floor at 190-vCPU widths (HOST_CPU_COUNT=190): override proof, SQL shapes + results, exit-hang test, slt
	$(call print_blue,"Running the floor at HOST_CPU_COUNT=190...")
	@HOST_CPU_COUNT=190 $(PYTHON) -c "from opteryx.compiled.platform import cpu_count; n = cpu_count(); assert n == 190, f'HOST_CPU_COUNT override not in effect: cpu_count() = {n}'; print('cpu_count() =', n)"
	@$(PYTEST) tests/unit/core/test_host_cpu_count_override.py -q
	@HOST_CPU_COUNT=190 VALIDATE_OPTIMIZER_PLANS=1 $(PYTHON) tests/integration/sql_battery/test_shapes_basic.py
	@HOST_CPU_COUNT=190 $(PYTEST) tests/integration/sql_battery/test_results_battery.py tests/unit/execution/test_driver_exit_after_consumer_error.py -q
	@HOST_CPU_COUNT=190 $(MAKE) --no-print-directory slt
	$(call print_green,"✓ floor passed at HOST_CPU_COUNT=190")

bench-is-null: check-python ## Benchmark c-native IS NULL / IS NOT NULL bytecode evaluation
	@$(PYTHON) dev/bench_is_null.py $(BENCH_ARGS)

# Native C++ test binaries are built into NATIVE_TEST_DIR. `make native-coverage` points it
# at its own directory and sets NATIVE_COV_FLAGS, so those binaries' hits are counted too.
NATIVE_TEST_DIR ?= /tmp/opteryx-tests
NATIVE_COV_FLAGS ?=

ORC_RLE_BENCH_ARGS ?= 7 128
ORC_RLE_TEST_FLAGS ?= -O2
# Override for sanitizers, e.g. -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer.
ORC_PRESENT_TEST_FLAGS ?= -O2

ORC_FIXED_ARGS ?=
ifeq ($(shell uname),Darwin)
  ORC_FIXED_LINK_FLAGS := -dynamiclib -undefined dynamic_lookup
  NATIVE_RTLIB :=
else
  ORC_FIXED_LINK_FLAGS := -shared
  # Signed __int128 overflow checks lower to __muloti4, which only compiler-rt provides (libgcc does not).
  NATIVE_RTLIB := --rtlib=compiler-rt
endif

.PHONY: bench-orc-fixed bench-orc-present bench-orc-rle orc-rle-test orc-present-test orc-timestamp-test orc-test
bench-orc-fixed: ## Benchmark native ORC fixed-width stripe decoding (ORC_FIXED_ARGS="--rounds ... --iterations ...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@clang++ -O3 -std=c++20 -Wall -Wextra -fPIC $(ORC_FIXED_LINK_FLAGS) -I$(CURDIR)/rugo/src -I$(CURDIR)/draken -I$(CURDIR)/third_party/cyan4973 $(CURDIR)/dev/bench_orc_fixed.cpp -o $(NATIVE_TEST_DIR)/bench_orc_fixed.so
	@TZ=UTC $(PYTHON) dev/bench_orc_fixed.py $(NATIVE_TEST_DIR)/bench_orc_fixed.so $(ORC_FIXED_ARGS)

ORC_PRESENT_ARGS ?=
bench-orc-present: ## Benchmark native ORC PRESENT/null decode (ORC_PRESENT_ARGS="...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@clang++ -O3 -std=c++20 -Wall -Wextra -fPIC $(ORC_FIXED_LINK_FLAGS) -I$(CURDIR)/rugo/src -I$(CURDIR)/draken -I$(CURDIR)/third_party/cyan4973 $(CURDIR)/dev/bench_orc_fixed.cpp -o $(NATIVE_TEST_DIR)/bench_orc_fixed.so
	@TZ=UTC $(PYTHON) dev/bench_orc_present.py $(NATIVE_TEST_DIR)/bench_orc_fixed.so $(ORC_PRESENT_ARGS)

bench-orc-rle: ## Benchmark native ORC RLEv2 decoding (ORC_RLE_BENCH_ARGS="rounds iterations")
	@mkdir -p $(NATIVE_TEST_DIR)
	@clang++ -O3 -std=c++20 -Wall -Wextra -I$(CURDIR) $(CURDIR)/dev/bench_orc_intrle.cpp -o $(NATIVE_TEST_DIR)/bench_orc_intrle
	@$(NATIVE_TEST_DIR)/bench_orc_intrle $(ORC_RLE_BENCH_ARGS)

orc-rle-test: ## Build and run the native ORC RLEv2 correctness tests
	@mkdir -p $(NATIVE_TEST_DIR)
	@clang++ $(NATIVE_COV_FLAGS) -std=c++20 $(ORC_RLE_TEST_FLAGS) -Wall -Wextra -I$(CURDIR) $(CURDIR)/tests/rugo/orc_rlev2_test.cpp -o $(NATIVE_TEST_DIR)/orc_rlev2_test
	@$(NATIVE_TEST_DIR)/orc_rlev2_test

orc-present-test: ## Build and run the native ORC PRESENT bitmap correctness tests
	@mkdir -p $(NATIVE_TEST_DIR)
	@clang++ $(NATIVE_COV_FLAGS) -std=c++20 $(ORC_PRESENT_TEST_FLAGS) -Wall -Wextra -I$(CURDIR) $(CURDIR)/tests/rugo/orc_present_test.cpp -o $(NATIVE_TEST_DIR)/orc_present_test
	@$(NATIVE_TEST_DIR)/orc_present_test

orc-timestamp-test: ## Build and run the native ORC timestamp conversion tests
	@mkdir -p $(NATIVE_TEST_DIR)
	@clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O2 -Wall -Wextra -I$(CURDIR) $(CURDIR)/tests/rugo/orc_timestamp_test.cpp -o $(NATIVE_TEST_DIR)/orc_timestamp_test
	@$(NATIVE_TEST_DIR)/orc_timestamp_test

i128-checked-test: ## Build and run the signed int128 overflow-multiply check against the builtin
	@mkdir -p $(NATIVE_TEST_DIR)
	@clang++ $(NATIVE_COV_FLAGS) $(NATIVE_RTLIB) -std=c++20 -O2 -Wall -Wextra -I$(CURDIR)/src/cpp $(CURDIR)/tests/compiled/i128_checked_test.cpp -o $(NATIVE_TEST_DIR)/i128_checked_test
	@$(NATIVE_TEST_DIR)/i128_checked_test

orc-test: ## Run ORC reader and native scan tests
	@$(PYTEST) tests/rugo/test_orc*.py tests/unit/connectors/test_orc_folder_dataset.py tests/unit/connectors/test_read_orc.py -q

rugo-floor: ## Run the rugo release floor (oracle + notebook actions + cli) — gates the rugo wheel
	$(call print_blue,"Running rugo release floor: parquet oracle conformance...")
	@$(PYTEST) tests/rugo/test_oracle_conformance.py -q
	$(call print_blue,"Running rugo release floor: csv oracle conformance...")
	@$(PYTEST) tests/rugo/test_csv_oracle_conformance.py -q
	$(call print_blue,"Running rugo release floor: csv predicate NULL semantics...")
	@$(PYTEST) tests/rugo/test_csv_predicate_nulls.py -q
	$(call print_blue,"Running rugo release floor: jsonl oracle conformance...")
	@$(PYTEST) tests/rugo/test_jsonl_oracle_conformance.py -q
	$(call print_blue,"Running rugo release floor: notebook actions...")
	@$(PYTEST) tests/rugo/test_notebook_actions.py -q
	$(call print_blue,"Running rugo release floor: cli...")
	@$(PYTEST) tests/rugo/test_cli.py -q

dt: ## Run draken unit tests
	$(call print_blue,"Running draken unit tests...")
	@clear || true
	@$(PYTEST) draken/tests/ -v --tb=short

rt: ## Run rugo unit tests
	$(call print_blue,"Running rugo unit tests...")
	@clear || true
	@$(PYTEST) tests/rugo/ -v --tb=short

st: ## Run skene regression suite (native C++ suite + Python binding/scan/dispatch tests)
	$(call print_blue,"Running skene native test suite...")
	@clear || true
	@$(MAKE) -C skene test $(if $(NATIVE_COV_FLAGS),BUILD=$(NATIVE_TEST_DIR)/skene DRAKEN_ROOT=$(CURDIR) OPT='-O2 $(NATIVE_COV_FLAGS)')
	$(call print_blue,"Running skene Python binding tests...")
	@$(PYTEST) tests/unit/skene/ tests/unit/operators/test_skene_latmat_scan.py \
	  tests/sql/test_dataset_formats.py tests/unit/planner/test_dataset_format.py \
	  -v --tb=short

NATIVE_TESTS := orc-rle-test orc-present-test orc-timestamp-test i128-checked-test err-latch-test \
	worker-exception-test pipeline-latch-test medius-test decoded-column-reset-test vector-rows-test chunk-cache-test \
	simd-find-test float-text-test carchar-set-test gb-block-store-test slab-pool-test packed-codes-test \
	variant-encode-test page-index-test rle-dict-test fsst-test column-input-build-test string-intern-table-test \
	compression-thread-exit-test mabel-zstd-test join-row-limit-test kernel-parity

nt: ## Run every native C++ test binary (runs them all; fails if any failed)
	@status=0; failed=''; \
	for t in $(NATIVE_TESTS); do $(MAKE) --no-print-directory $$t || { status=1; failed="$$failed $$t"; }; done; \
	if [ $$status != 0 ]; then echo "nt FAILED:$$failed" >&2; fi; \
	exit $$status

# The connector unit tests are offline by design. opteryx loads .env from the cwd, so the
# live-service settings are blanked to keep a local run off live GCS, Postgres and Valkey.
OFFLINE_ENV := GOOGLE_APPLICATION_CREDENTIALS= CLOUDSDK_CONFIG=/nonexistent-gcloud-config TOKEN= \
	DATA_CATALOG_CONNECTION= DATA_CATALOG_STORAGE= VALKEY_CONNECTION= KVSTORE_LOCATION= KVSTORE_LAYERS= \
	AISTOR_ENDPOINT= GCS_BUCKET= FIRESTORE_DATABASE= SECRET_MANAGER_USERNAME= SECRET_MANAGER_PASSWORD=

ct: ## Run the connector unit tests offline (live-service settings blanked)
	@$(OFFLINE_ENV) $(PYTEST) tests/unit/connectors -q

# `make ci` = CI's regression_matrix and opteryx_iceberg jobs (regression_suite.yaml) run offline: `pytest
# tests/` minus tests/fuzzing and the `live`-marked tests (GCS, PostgreSQL), then tests/rugo
# (pyproject's norecursedirs keeps `pytest tests` out of every `rugo` directory, so it runs as
# its own step), then the opteryx-iceberg suite (sibling checkout; its Lakekeeper tests skip
# without the stack).
# Offline three ways: live settings blanked (.env never overrides a set variable), proxies
# for curl/grpc/requests pointed at a closed port, and dev/pytest_offline_guard.py
# refusing any Python socket off this machine - an unmarked live test FAILS, never runs.
CI_OFFLINE_ENV := $(OFFLINE_ENV) MANUAL_TEST= GCP_PROJECT_ID= POSTGRES_TEST_CONNECTION= \
	HTTPS_PROXY=http://127.0.0.1:9 HTTP_PROXY=http://127.0.0.1:9 ALL_PROXY=http://127.0.0.1:9 \
	https_proxy=http://127.0.0.1:9 http_proxy=http://127.0.0.1:9 all_proxy=http://127.0.0.1:9 \
	NO_PROXY=localhost,127.0.0.1,::1 no_proxy=localhost,127.0.0.1,::1 \
	OPTERYX_DEBUG=1 VALIDATE_OPTIMIZER_PLANS=1 MAX_LOCAL_BUFFER_CAPACITY=100
ICEBERG_DIR := $(CURDIR)/../opteryx-iceberg

ci: ## CI's regression_matrix set offline: pytest tests/ (no fuzzing, no `live`) + tests/rugo + opteryx-iceberg (required for sign-off)
	@test -d $(ICEBERG_DIR) || { echo "make ci: $(ICEBERG_DIR) missing - clone mabel-dev/opteryx-iceberg beside this repo"; exit 1; }
	@$(CI_OFFLINE_ENV) PYTHONPATH=$(CURDIR)/dev $(PYTEST) -p pytest_offline_guard -m "not live" --ignore=tests/fuzzing -q -n 4 --dist loadfile
	@$(CI_OFFLINE_ENV) PYTHONPATH=$(CURDIR)/dev $(PYTEST) -p pytest_offline_guard -m "not live" tests/rugo -q
	@cd $(ICEBERG_DIR) && $(CI_OFFLINE_ENV) PYTHONPATH=$(CURDIR):$(ICEBERG_DIR):$(CURDIR)/dev OPTERYX_CORE_ROOT=$(CURDIR) \
		$(PYTEST) -p pytest_offline_guard -p no:cacheprovider tests/ -q

et: compile ## Run expression engine tests (value-checked gates)
	$(call print_blue,"Running expression engine tests...")
	@clear || true
	@$(PYTEST) tests/test_expression_engine.py -v --tb=short

err-latch-test: ## Build (ASan) and run the executor ErrCtx message-lifetime test
	$(call print_blue,"Building and running executor error-latch test under ASan...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@cd $(NATIVE_TEST_DIR) && \
	  clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O1 -g -fsanitize=address -fno-omit-frame-pointer -pthread \
	    -I$(CURDIR) \
	    -I$(CURDIR)/draken \
	    -I$(CURDIR)/third_party/ankerl \
	    -I$(CURDIR)/draken/core \
	    -I$(CURDIR)/src/cpp \
	    -I$(CURDIR)/src/cpp/engine \
	    -I$(CURDIR)/third_party/cyan4973 \
	    -I$(shell $(PYTHON) -c "import sysconfig; print(sysconfig.get_paths()['include'])") \
	    $(CURDIR)/src/cpp/engine/test_err_latch.cpp \
	    $(CURDIR)/draken/core/trace_bridge.cpp \
	    $(CURDIR)/draken/core/mem_account.cpp \
	    $(CURDIR)/draken/core/slab_pool.cpp \
	    -o test_err_latch
	@$(NATIVE_TEST_DIR)/test_err_latch
	$(call print_green,"✓ Executor error-latch test passed")

worker-exception-test: ## Build (ASan) and run the executor worker C++-exception -> ErrCtx test
	$(call print_blue,"Building and running executor worker-exception test under ASan...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@cd $(NATIVE_TEST_DIR) && \
	  clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O1 -g -fsanitize=address -fno-omit-frame-pointer -pthread \
	    -I$(CURDIR) \
	    -I$(CURDIR)/draken \
	    -I$(CURDIR)/third_party/ankerl \
	    -I$(CURDIR)/third_party/bshoshany \
	    -I$(CURDIR)/draken/core \
	    -I$(CURDIR)/src/cpp \
	    -I$(CURDIR)/src/cpp/engine \
	    -I$(CURDIR)/third_party/cyan4973 \
	    -I$(shell $(PYTHON) -c "import sysconfig; print(sysconfig.get_paths()['include'])") \
	    $(CURDIR)/src/cpp/engine/test_worker_exception.cpp \
	    $(CURDIR)/opteryx/compiled/thread_pool_bridge.cpp \
	    $(CURDIR)/draken/core/trace_bridge.cpp \
	    $(CURDIR)/draken/core/mem_account.cpp \
	    $(CURDIR)/draken/core/slab_pool.cpp \
	    -o test_worker_exception
	@$(NATIVE_TEST_DIR)/test_worker_exception
	$(call print_green,"✓ Executor worker-exception test passed")

pipeline-latch-test: ## Build (ASan) and run the per-pipeline completion latch test (pipelines on different threads share the pool)
	$(call print_blue,"Building and running pipeline latch test under ASan...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@cd $(NATIVE_TEST_DIR) && \
	  clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O1 -g -fsanitize=address -fno-omit-frame-pointer -pthread \
	    -I$(CURDIR) \
	    -I$(CURDIR)/draken \
	    -I$(CURDIR)/third_party/ankerl \
	    -I$(CURDIR)/third_party/bshoshany \
	    -I$(CURDIR)/draken/core \
	    -I$(CURDIR)/src/cpp \
	    -I$(CURDIR)/src/cpp/engine \
	    -I$(CURDIR)/third_party/cyan4973 \
	    -I$(CURDIR)/skene/include \
	    -I$(CURDIR)/skene/src \
	    -I$(shell $(PYTHON) -c "import sysconfig; print(sysconfig.get_paths()['include'])") \
	    $(CURDIR)/src/cpp/engine/test_pipeline_latch.cpp \
	    $(CURDIR)/opteryx/compiled/thread_pool_bridge.cpp \
	    $(CURDIR)/draken/core/trace_bridge.cpp \
	    $(CURDIR)/draken/core/mem_account.cpp \
	    $(CURDIR)/draken/core/slab_pool.cpp \
	    -o test_pipeline_latch
	@$(NATIVE_TEST_DIR)/test_pipeline_latch
	$(call print_green,"✓ Pipeline latch test passed")

medius-test: ## Build and run the Medius bounded middle-tier tests
	$(call print_blue,"Building and running Medius tests...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@cd $(NATIVE_TEST_DIR) && \
	  clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O2 -DNDEBUG \
	    -I$(CURDIR) \
	    -I$(CURDIR)/draken \
	    -I$(CURDIR)/third_party/ankerl \
	    -I$(CURDIR)/draken/simd \
	    -I$(CURDIR)/third_party/mabel/carchar \
	    -I$(CURDIR)/third_party/mabel/medius \
	    -I$(CURDIR)/draken/core \
	    -o medius_test $(CURDIR)/third_party/mabel/medius/medius_test.cpp \
	    $(CURDIR)/draken/core/mem_account.cpp \
	    $(CURDIR)/draken/core/slab_pool.cpp
	@$(NATIVE_TEST_DIR)/medius_test

CARCHAR_CONTEST_CXX = clang++ -std=c++20 -O2 -Wall -Wextra -DNDEBUG -DCONTEST_WITH_PROD \
	    -I$(CURDIR) -I$(CURDIR)/draken -I$(CURDIR)/draken/simd \
	    -I$(CURDIR)/third_party/mabel/carchar -I$(CURDIR)/scratch/carchar_contest \
	    $(CURDIR)/scratch/carchar_contest/contest.cpp $(CURDIR)/draken/core/mem_account.cpp $(CURDIR)/draken/core/slab_pool.cpp

carchar-contest-check: ## Build and run the carchar beauty-contest correctness check (light; no timing)
	$(call print_blue,"Building and running carchar contest correctness check...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@cd $(NATIVE_TEST_DIR) && $(CARCHAR_CONTEST_CXX) -o carchar_contest
	@$(NATIVE_TEST_DIR)/carchar_contest check

carchar-contest-build: ## Build the carchar beauty-contest bench binary only (does not run it)
	@mkdir -p $(NATIVE_TEST_DIR)
	@cd $(NATIVE_TEST_DIR) && $(CARCHAR_CONTEST_CXX) -o carchar_contest
	@echo "built $(NATIVE_TEST_DIR)/carchar_contest (run: see scratch/carchar_contest/RUNBOOK.md)"

decoded-column-reset-test: ## Build and run the DecodedColumn::reset() completeness test
	$(call print_blue,"Building and running DecodedColumn reset completeness test...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@cd $(NATIVE_TEST_DIR) && \
	  clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O2 -Wall -Wextra \
	    -I$(CURDIR)/rugo/src/parquet \
	    -I$(CURDIR)/draken \
	    -I$(CURDIR)/third_party/ankerl \
	    $(CURDIR)/rugo/src/parquet/decoded_column_reset_test.cpp \
	    $(CURDIR)/draken/core/mem_account.cpp \
	    $(CURDIR)/draken/core/slab_pool.cpp \
	    -o decoded_column_reset_test
	@$(NATIVE_TEST_DIR)/decoded_column_reset_test
	$(call print_green,"✓ DecodedColumn reset completeness test passed")

vector-rows-test: ## Build and run the FINITE_VECTOR level-run test under ASan/UBSan
	$(call print_blue,"Building and running vector rows test...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O1 -g -Wall -Wextra -fsanitize=address,undefined -fno-omit-frame-pointer \
	    -I$(CURDIR)/rugo/src/parquet -I$(CURDIR)/draken/simd -I$(CURDIR)/draken \
	    $(CURDIR)/rugo/src/parquet/vector_rows_test.cpp \
	    $(CURDIR)/rugo/src/parquet/decode_encodings.cpp \
	    $(CURDIR)/draken/core/mem_account.cpp \
	    $(CURDIR)/draken/core/slab_pool.cpp \
	    -o $(NATIVE_TEST_DIR)/vector_rows_test
	@$(NATIVE_TEST_DIR)/vector_rows_test
	$(call print_green,"✓ vector rows test passed")

string-intern-table-test: ## Build and run the parquet string intern table lookup-length test
	$(call print_blue,"Building and running string intern table test...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@cd $(NATIVE_TEST_DIR) && \
	  clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O2 -Wall -Wextra $(KEY_ID128_ARCH) \
	    -I$(CURDIR)/draken -I$(CURDIR)/draken/core -I$(CURDIR)/third_party/cyan4973 \
	    $(CURDIR)/rugo/src/parquet/string_intern_table_test.cpp \
	    -o string_intern_table_test
	@$(NATIVE_TEST_DIR)/string_intern_table_test
	$(call print_green,"✓ String intern table test passed")

compression-thread-exit-test: ## Build and run the test that decompression contexts are freed with their thread
	$(call print_blue,"Building and running decompression context thread-exit test...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@cd $(NATIVE_TEST_DIR) && \
	  clang -O2 -r -nostdlib -I$(CURDIR)/third_party/libdeflate \
	    $(CURDIR)/third_party/lz4/lz4.c \
	    $(CURDIR)/third_party/libdeflate/lib/deflate_decompress.c \
	    $(CURDIR)/third_party/libdeflate/lib/gzip_decompress.c \
	    $(CURDIR)/third_party/libdeflate/lib/crc32.c \
	    $(CURDIR)/third_party/libdeflate/lib/utils.c \
	    $(CURDIR)/third_party/libdeflate/lib/arm/cpu_features.c \
	    $(CURDIR)/third_party/libdeflate/lib/x86/cpu_features.c \
	    -o compression_thread_exit_codecs.o && \
	  clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O2 \
	    -I$(CURDIR) -I$(CURDIR)/draken -I$(CURDIR)/draken/core -I$(CURDIR)/rugo/src/parquet \
	    -I$(CURDIR)/third_party/mabel \
	    -I$(CURDIR)/third_party/snappy -I$(CURDIR)/third_party/lz4 \
	    -I$(CURDIR)/third_party/libdeflate \
	    $(CURDIR)/rugo/src/parquet/compression_thread_exit_test.cpp \
	    $(CURDIR)/draken/core/mem_account.cpp \
	    $(CURDIR)/draken/core/slab_pool.cpp \
	    $(CURDIR)/third_party/snappy/snappy.cc \
	    $(CURDIR)/third_party/snappy/snappy-sinksource.cc \
	    $(CURDIR)/third_party/snappy/snappy-stubs-internal.cc \
	    compression_thread_exit_codecs.o -o compression_thread_exit_test
	@$(NATIVE_TEST_DIR)/compression_thread_exit_test
	$(call print_green,"✓ Decompression context thread-exit test passed")

mabel-zstd-test: ## Build and run the mabel zstd decoder tests against libzstd, under ASan/UBSan
	$(call print_blue,"Building and running mabel zstd decoder tests...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O1 -g -Wall -Wextra -fsanitize=address,undefined -fno-sanitize-recover=undefined \
	    -fno-omit-frame-pointer -pthread -DZSTD_DISABLE_ASM=1 \
	    -DHUF_FORCE_DECOMPRESS_X1 -DHUF_DISABLE_FAST_DECODE \
	    -I$(CURDIR)/third_party/zstd -I$(CURDIR)/third_party/zstd/common -I$(CURDIR)/third_party/cyan4973 \
	    $(CURDIR)/third_party/mabel/zstd/mabel_zstd_test.cpp \
	    $(CURDIR)/third_party/mabel/zstd/mabel_zstd.cpp \
	    $(CURDIR)/third_party/zstd/common/*.cpp \
	    $(CURDIR)/third_party/zstd/compress/*.cpp \
	    $(CURDIR)/third_party/zstd/decompress/*.cpp \
	    -o $(NATIVE_TEST_DIR)/mabel_zstd_test
	@$(NATIVE_TEST_DIR)/mabel_zstd_test
	$(call print_green,"✓ mabel zstd decoder tests passed")

chunk-cache-test: ## Build and run the chunk cache policy tests (S3-FIFO admission, cost-weighted CLOCK)
	$(call print_blue,"Building and running chunk cache policy tests...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@cd $(NATIVE_TEST_DIR) && \
	  clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O1 -Wall -Wextra \
	    -I$(CURDIR)/draken/core \
	    $(CURDIR)/draken/core/chunk_cache_test.cpp \
	    $(CURDIR)/draken/core/chunk_cache.cpp \
	    $(CURDIR)/draken/core/mem_account.cpp \
	    $(CURDIR)/draken/core/slab_pool.cpp \
	    -o chunk_cache_test
	@$(NATIVE_TEST_DIR)/chunk_cache_test
	$(call print_green,"✓ chunk cache policy tests passed")

simd-find-test: ## Build and run the substring-search (simd_find.h) + parquet page-search oracle test under ASan/UBSan
	$(call print_blue,"Building and running simd_find / page search oracle tests...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O1 -g -Wall -Wextra -fsanitize=address,undefined -fno-omit-frame-pointer \
	    -I$(CURDIR)/draken -I$(CURDIR)/draken/simd -I$(CURDIR)/rugo/src/parquet -I$(CURDIR)/third_party/utf8h \
	    -I$(CURDIR)/third_party/ankerl \
	    $(CURDIR)/draken/simd/simd_find_test.cpp \
	    -o $(NATIVE_TEST_DIR)/simd_find_test
	@$(NATIVE_TEST_DIR)/simd_find_test
	$(call print_green,"✓ simd_find / page search oracle tests passed")

FLOAT_TEXT_INCLUDES = -I$(CURDIR)/draken -I$(CURDIR)/draken/core -I$(CURDIR)/third_party/cyan4973 \
    -I$(CURDIR)/third_party/jkjeon/include

float-text-test: ## Reference gate: dragonbox float/double text vs std::to_chars + a plain repr layout, under ASan/UBSan (sampled)
	$(call print_blue,"Building and running float text reference gate...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O1 -g -Wall -Wextra -fsanitize=address,undefined -fno-omit-frame-pointer \
	    $(FLOAT_TEXT_INCLUDES) $(CURDIR)/draken/interop/float_text_test.cpp -o $(NATIVE_TEST_DIR)/float_text_test
	@$(NATIVE_TEST_DIR)/float_text_test
	$(call print_green,"✓ float text reference gate passed")

float-text-exhaustive: ## Same gate over all 2^32 float32 patterns + 100M doubles, optimised, all cores (minutes)
	$(call print_blue,"Building and running the exhaustive float text reference gate...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@clang++ -std=c++20 -O2 -Wall -Wextra $(FLOAT_TEXT_INCLUDES) $(CURDIR)/draken/interop/float_text_test.cpp \
	    -o $(NATIVE_TEST_DIR)/float_text_exhaustive
	@$(NATIVE_TEST_DIR)/float_text_exhaustive --exhaustive
	$(call print_green,"✓ exhaustive float text reference gate passed")

# The hardware AES round for key-id128-test: both wheels' ISA floors carry AES.
KEY_ID128_ARCH := $(if $(filter x86_64 amd64,$(shell uname -m)),-maes -msse4.1,-march=armv8-a+crc+aes)
KEY_ID128_CXX = clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O1 -g -Wall -Wextra -fsanitize=address,undefined \
    -fno-omit-frame-pointer $(KEY_ID128_ARCH) -I$(CURDIR)/draken -I$(CURDIR)/draken/core -I$(CURDIR)/third_party/cyan4973 \
    $(CURDIR)/src/cpp/engine/test_key_id128.cpp

key-id128-test: ## Build and run the E39 KeyId128 self-check (hardware vs scalar AES, identity properties) under ASan/UBSan
	$(call print_blue,"Building and running KeyId128 tests...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@$(KEY_ID128_CXX) -o $(NATIVE_TEST_DIR)/test_key_id128_hw
	@$(KEY_ID128_CXX) -DDRAKEN_AES_FORCE_SCALAR -o $(NATIVE_TEST_DIR)/test_key_id128_scalar
	@test "$$($(NATIVE_TEST_DIR)/test_key_id128_hw digest)" = "$$($(NATIVE_TEST_DIR)/test_key_id128_scalar digest)" \
	    || (echo "FAIL: hardware and scalar AES rounds differ"; exit 1)
	@echo "aes round parity: hardware == scalar"
	@$(NATIVE_TEST_DIR)/test_key_id128_hw

carchar-set-test: ## Build and run the CarcharSet batched-probe (mark_new) oracle test under ASan/UBSan
	$(call print_blue,"Building and running CarcharSet batched-probe tests...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O1 -g -Wall -Wextra -fsanitize=address,undefined -fno-omit-frame-pointer \
	    -I$(CURDIR)/third_party/mabel/carchar -I$(CURDIR)/draken/simd \
	    -I$(CURDIR)/draken -I$(CURDIR)/draken/core \
	    $(CURDIR)/src/cpp/engine/test_carchar_set_batch.cpp \
	    $(CURDIR)/draken/core/mem_account.cpp \
	    -o $(NATIVE_TEST_DIR)/test_carchar_set_batch
	@$(NATIVE_TEST_DIR)/test_carchar_set_batch

join-row-limit-test: ## Build and run the join build row-id limit test (forged row counts) under ASan/UBSan
	$(call print_blue,"Building and running join row limit test...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O1 -g -w -fsanitize=address,undefined -fno-omit-frame-pointer -pthread \
	    $(KEY_ID128_ARCH) $(DRAKEN_KERNEL_INCLUDES) -I$(CURDIR)/src/cpp/engine -I$(CURDIR)/opteryx/operators/aggregate \
	    -I$(CURDIR)/third_party/bshoshany -I$(CURDIR)/third_party/mabel/carchar -I$(CURDIR)/third_party/mabel/medius \
	    -I$(CURDIR)/third_party/mabel/parvi -I$(CURDIR)/skene/include -I$(CURDIR)/skene/src \
	    -I$(shell $(PYTHON) -c "import sysconfig; print(sysconfig.get_paths()['include'])") \
	    $(CURDIR)/src/cpp/engine/test_join_row_limit.cpp \
	    $(CURDIR)/draken/core/vector_alloc.cpp \
	    $(CURDIR)/draken/core/trace_bridge.cpp \
	    $(CURDIR)/draken/core/mem_account.cpp \
	    $(CURDIR)/draken/core/slab_pool.cpp \
	    -o $(NATIVE_TEST_DIR)/test_join_row_limit
	@$(NATIVE_TEST_DIR)/test_join_row_limit
	$(call print_green,"✓ Join row limit test passed")

gb-block-store-test: ## Build and run the GROUP BY block store tests (pool, segmented arrays, arena) under ASan
	$(call print_blue,"Building and running GROUP BY block store tests...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O1 -g -Wall -Wextra -fsanitize=address,undefined -fno-omit-frame-pointer \
	    -I$(CURDIR)/draken -I$(CURDIR)/draken/core -I$(CURDIR)/src/cpp/engine \
	    $(CURDIR)/src/cpp/engine/test_gb_block_store.cpp \
	    $(CURDIR)/draken/core/mem_account.cpp \
	    $(CURDIR)/draken/core/slab_pool.cpp \
	    -o $(NATIVE_TEST_DIR)/test_gb_block_store
	@$(NATIVE_TEST_DIR)/test_gb_block_store
	$(call print_green,"✓ GROUP BY block store tests passed")

slab-pool-test: ## Build and run the draken slab pool tests (tiers, classes, runs, budget, threads) under ASan/UBSan
	$(call print_blue,"Building and running slab pool tests...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O1 -g -Wall -Wextra -fsanitize=address,undefined -fno-omit-frame-pointer -pthread \
	    -I$(CURDIR)/draken -I$(CURDIR)/draken/core \
	    $(CURDIR)/draken/core/test_slab_pool.cpp \
	    $(CURDIR)/draken/core/mem_account.cpp \
	    $(CURDIR)/draken/core/slab_pool.cpp \
	    -o $(NATIVE_TEST_DIR)/test_slab_pool
	@$(NATIVE_TEST_DIR)/test_slab_pool
	$(call print_green,"✓ slab pool tests passed")

packed-codes-test: ## Build and run the one-pass packed dictionary code decoder tests under ASan/UBSan
	$(call print_blue,"Building and running packed dictionary code tests...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O1 -g -Wall -Wextra -fsanitize=address,undefined -fno-omit-frame-pointer \
	    -I$(CURDIR)/rugo/src/parquet -I$(CURDIR)/src/cpp -I$(CURDIR)/draken/simd \
	    -I$(CURDIR)/draken -I$(CURDIR)/draken/core -I$(CURDIR) \
	    $(CURDIR)/rugo/src/parquet/packed_codes_test.cpp \
	    $(CURDIR)/rugo/src/parquet/decode_encodings.cpp \
	    $(CURDIR)/draken/core/mem_account.cpp \
	    $(CURDIR)/draken/core/slab_pool.cpp \
	    -o $(NATIVE_TEST_DIR)/packed_codes_test
	@$(NATIVE_TEST_DIR)/packed_codes_test
	$(call print_green,"✓ packed dictionary code tests passed")

VARIANT_ENCODE_INCLUDES = -I$(CURDIR)/rugo/src/parquet -I$(CURDIR)/draken -I$(CURDIR)/draken/core \
    -I$(CURDIR)/draken/simd -I$(CURDIR)/third_party/yyjson/src -I$(CURDIR)/third_party/fastfloat \
    -I$(CURDIR)/third_party/mabel -I$(CURDIR)/third_party/mabel/base64 -I$(CURDIR)/third_party/mabel/carchar \
    -I$(CURDIR)/third_party/cyan4973 -I$(CURDIR)/third_party/jkjeon/include -I$(CURDIR)/third_party/ankerl \
    -I$(CURDIR)

variant-encode-test: ## Build and run the JSON -> Variant encoder / shredder tests under ASan/UBSan
	$(call print_blue,"Building and running Variant encoder tests...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@clang $(NATIVE_COV_FLAGS) -std=c11 -O1 -g -w -fsanitize=address,undefined $(VARIANT_ENCODE_INCLUDES) -c \
	    $(CURDIR)/third_party/yyjson/src/yyjson.c -o $(NATIVE_TEST_DIR)/variant_encode_yyjson.o
	@clang $(NATIVE_COV_FLAGS) -std=c11 -O1 -g -w -fsanitize=address,undefined $(VARIANT_ENCODE_INCLUDES) -c \
	    $(CURDIR)/third_party/mabel/base64/_base64.c -o $(NATIVE_TEST_DIR)/variant_encode_b64.o
	@clang $(NATIVE_COV_FLAGS) -std=c11 -O1 -g -w -fsanitize=address,undefined $(VARIANT_ENCODE_INCLUDES) -c \
	    $(CURDIR)/third_party/mabel/base64/_base64_dispatch.c -o $(NATIVE_TEST_DIR)/variant_encode_b64_dispatch.o
	@clang $(NATIVE_COV_FLAGS) -std=c11 -O1 -g -w -fsanitize=address,undefined $(VARIANT_ENCODE_INCLUDES) -c \
	    $(CURDIR)/third_party/mabel/base64/_base64_neon.c -o $(NATIVE_TEST_DIR)/variant_encode_b64_neon.o
	@clang $(NATIVE_COV_FLAGS) -std=c11 -O1 -g -w -fsanitize=address,undefined $(VARIANT_ENCODE_INCLUDES) -c \
	    $(CURDIR)/third_party/mabel/base64/_base64_avx2.c -o $(NATIVE_TEST_DIR)/variant_encode_b64_avx2.o
	@clang $(NATIVE_COV_FLAGS) -std=c11 -O1 -g -w -fsanitize=address,undefined $(VARIANT_ENCODE_INCLUDES) -c \
	    $(CURDIR)/third_party/mabel/base64/_base64_rvv.c -o $(NATIVE_TEST_DIR)/variant_encode_b64_rvv.o
	@clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O1 -g -Wall -Wextra -fsanitize=address,undefined -fno-omit-frame-pointer \
	    $(VARIANT_ENCODE_INCLUDES) $(CURDIR)/rugo/src/parquet/variant_encode_test.cpp \
	    $(NATIVE_TEST_DIR)/variant_encode_yyjson.o $(NATIVE_TEST_DIR)/variant_encode_b64.o \
	    $(NATIVE_TEST_DIR)/variant_encode_b64_dispatch.o $(NATIVE_TEST_DIR)/variant_encode_b64_neon.o \
	    $(NATIVE_TEST_DIR)/variant_encode_b64_avx2.o $(NATIVE_TEST_DIR)/variant_encode_b64_rvv.o \
	    -o $(NATIVE_TEST_DIR)/variant_encode_test
	@$(NATIVE_TEST_DIR)/variant_encode_test
	$(call print_green,"✓ Variant encoder tests passed")

column-input-build-test: ## Build and run the parquet writer's column conversion test (validity per logical row) under ASan/UBSan
	$(call print_blue,"Building and running column input build tests...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@clang $(NATIVE_COV_FLAGS) -std=c11 -O1 -g -w -fsanitize=address,undefined -c \
	    $(CURDIR)/third_party/yyjson/src/yyjson.c -o $(NATIVE_TEST_DIR)/column_input_build_yyjson.o
	@clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O1 -g -Wall -Wextra -fsanitize=address,undefined -fno-omit-frame-pointer \
	    -I$(CURDIR)/rugo/src/parquet -I$(CURDIR)/rugo/src -I$(CURDIR)/draken -I$(CURDIR)/third_party/zstd \
	    -I$(CURDIR)/third_party/zstd/lib -I$(CURDIR)/third_party/ankerl -I$(CURDIR)/third_party/cyan4973 \
	    -I$(CURDIR)/third_party/bshoshany -I$(CURDIR)/third_party/fastfloat -I$(CURDIR)/third_party/yyjson/src \
	    $(CURDIR)/tests/rugo/column_input_build_test.cpp $(CURDIR)/draken/core/mem_account.cpp \
	    $(CURDIR)/draken/core/slab_pool.cpp $(NATIVE_TEST_DIR)/column_input_build_yyjson.o \
	    -o $(NATIVE_TEST_DIR)/column_input_build_test
	@$(NATIVE_TEST_DIR)/column_input_build_test
	$(call print_green,"✓ column input build tests passed")

page-index-test: ## Build and run the PageIndex (ColumnIndex/OffsetIndex) parse + page-predicate tests
	$(call print_blue,"Building and running PageIndex tests...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@cd $(NATIVE_TEST_DIR) && \
	  clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O1 -Wall -Wextra \
	    -I$(CURDIR)/rugo/src/parquet \
	    -I$(CURDIR)/third_party/ankerl \
	    $(CURDIR)/rugo/src/parquet/page_index.cpp \
	    $(CURDIR)/rugo/src/parquet/page_index_test.cpp \
	    -o page_index_test
	@$(NATIVE_TEST_DIR)/page_index_test
	$(call print_green,"✓ PageIndex tests passed")

fsst-test: ## Build and run the FSST encoder checks; FSST_ARRAYS=<file> adds fsst-rs conformance
	$(call print_blue,"Building and running FSST tests...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O1 -Wall -I$(CURDIR)/rugo/src \
	  $(CURDIR)/rugo/src/fsst_test.cpp -o $(NATIVE_TEST_DIR)/fsst_test
	@$(NATIVE_TEST_DIR)/fsst_test $(FSST_ARRAYS)

rle-dict-test: ## Build and run the RLE skip-dense -> Dict direct-builder tests
	$(call print_blue,"Building and running RLE direct-dict tests...")
	@mkdir -p $(NATIVE_TEST_DIR)
	@cd $(NATIVE_TEST_DIR) && \
	  clang++ $(NATIVE_COV_FLAGS) -std=c++20 -O1 -DNDEBUG \
	    -DHAVE_SNAPPY=1 -DHAVE_ZSTD=1 -DZSTD_STATIC_LINKING_ONLY=1 -DHAVE_CONFIG_H=1 \
	    -I$(CURDIR)/rugo/src/parquet \
	    -I$(CURDIR)/third_party/ankerl \
	    -I$(CURDIR) \
	    -I$(CURDIR)/src/cpp \
	    -I$(CURDIR)/draken \
	    -I$(CURDIR)/draken/core \
	    -I$(CURDIR)/draken/simd \
	    -I$(CURDIR)/src/c \
	    -I$(CURDIR)/third_party/mabel \
	    -I$(CURDIR)/third_party/mabel/base16 \
	    -I$(CURDIR)/third_party/mabel/base64 \
	    -I$(CURDIR)/third_party/mabel/base85 \
	    -I$(CURDIR)/third_party/mabel/carchar \
	    -I$(CURDIR)/third_party/mabel/parvi \
	    -I$(CURDIR)/third_party/fastfloat \
	    -I$(CURDIR)/third_party/fastfloat/fast_float \
	    -I$(CURDIR)/third_party/yyjson/src \
	    -I$(CURDIR)/third_party/re2 \
	    -I$(CURDIR)/third_party/cyan4973 \
	    -I$(CURDIR)/third_party/tdigest-c/src \
	    -I$(CURDIR)/third_party/ulfjack/ryu \
	    -I$(CURDIR)/third_party/nanobind \
	    -I$(CURDIR)/third_party/crypto \
	    -I$(CURDIR)/third_party/bshoshany \
	    -I$(CURDIR)/third_party/moodycamel \
	    -I$(CURDIR)/third_party/boost_math \
	    -I$(CURDIR)/third_party/utf8h \
	    -I$(CURDIR)/third_party/pcg \
	    -I$(CURDIR)/third_party/snappy \
	    -I$(CURDIR)/third_party/zstd \
	    -I$(CURDIR)/third_party/zstd/common \
	    -I$(CURDIR)/third_party/zstd/decompress \
	    -I$(CURDIR)/third_party/lz4 \
	    -I$(CURDIR)/third_party/miniz \
	    $(CURDIR)/rugo/src/parquet/rle_direct_dict_test.cpp \
	    $(CURDIR)/draken/core/mem_account.cpp \
	    $(CURDIR)/draken/core/slab_pool.cpp \
	    -o rle_direct_dict_test
	@$(NATIVE_TEST_DIR)/rle_direct_dict_test
	$(call print_green,"✓ RLE direct-dict tests passed")

kernel-parity: ## Build and run Phase 9a C ABI parity test
	$(call print_blue,"Building and running C ABI parity test...")
	@mkdir -p $(NATIVE_TEST_DIR)/kernel-parity
	@cd $(NATIVE_TEST_DIR)/kernel-parity && \
	  clang -std=c11 -O3 -w $(DRAKEN_KERNEL_INCLUDES) -c $(DRAKEN_KERNEL_C_SRCS)
	@cd $(NATIVE_TEST_DIR)/kernel-parity && \
	  clang++ -std=c++20 -O3 -w $(DRAKEN_KERNEL_INCLUDES) \
	    -I$(CURDIR)/third_party/re2 \
	    $(CURDIR)/draken/ops/kernels/c_abi_test.cpp \
	    $(DRAKEN_KERNEL_SRCS) \
	    $(TYRAN_COMPILER_SRCS) \
	    $(NATIVE_TEST_DIR)/kernel-parity/*.o \
	    -o c_abi_test
	@$(NATIVE_TEST_DIR)/kernel-parity/c_abi_test
	$(call print_green,"✓ C ABI parity test passed")

# The draken C-ABI kernel TUs. kernel_registry.cpp's registry table names every
# kernel, so the whole set has to be linked even when a standalone binary only
# calls one of them. Mirrors the list in build_common.py — keep them in step.
DRAKEN_KERNEL_SRCS := \
	$(CURDIR)/draken/core/vector_alloc.cpp \
	$(CURDIR)/draken/core/mem_account.cpp \
	    $(CURDIR)/draken/core/slab_pool.cpp \
	$(CURDIR)/draken/ops/compare_dv.cpp \
	$(CURDIR)/draken/ops/arithmetic_dv.cpp \
	$(CURDIR)/draken/ops/kernels/error_handling.cpp \
	$(CURDIR)/draken/ops/kernels/result_helpers.cpp \
	$(CURDIR)/draken/ops/kernels/kernel_registry.cpp \
	$(CURDIR)/draken/ops/kernels/cast_numeric.cpp \
	$(CURDIR)/draken/ops/kernels/cast_string.cpp \
	$(CURDIR)/draken/ops/kernels/cast_temporal.cpp \
	$(CURDIR)/draken/ops/kernels/cast_dispatch.cpp \
	$(CURDIR)/draken/ops/kernels/extraction.cpp \
	$(CURDIR)/draken/ops/kernels/binary_op_other.cpp \
	$(CURDIR)/draken/ops/kernels/binary_op_temporal.cpp \
	$(CURDIR)/draken/ops/kernels/binop_dispatch.cpp \
	$(CURDIR)/draken/ops/kernels/function_kernels.cpp \
	$(CURDIR)/draken/ops/kernels/string_trim.cpp \
	$(CURDIR)/draken/ops/kernels/string_reverse_initcap.cpp \
	$(CURDIR)/draken/ops/kernels/string_pad.cpp \
	$(CURDIR)/draken/ops/kernels/string_replace_soundex.cpp \
	$(CURDIR)/draken/ops/kernels/string_humanize.cpp \
	$(CURDIR)/draken/ops/kernels/function_hash_encoding.cpp \
	$(CURDIR)/draken/ops/kernels/function_codec.cpp \
	$(CURDIR)/draken/ops/kernels/function_array_json.cpp \
	$(CURDIR)/draken/ops/kernels/function_temporal.cpp \
	$(CURDIR)/draken/ops/kernels/function_numeric.cpp \
	$(CURDIR)/draken/ops/kernels/function_string_extra.cpp \
	$(CURDIR)/draken/ops/kernels/function_null_conditional.cpp \
	$(CURDIR)/draken/ops/kernels/function_vector_distance.cpp \
	$(CURDIR)/draken/ops/kernels/function_rlike.cpp \
	$(CURDIR)/draken/ops/kernels/function_regexp.cpp \
	$(CURDIR)/tyran/src/program.cpp \
	$(CURDIR)/tyran/src/matcher.cpp \
	$(CURDIR)/draken/ops/kernels/function_like_any.cpp \
	$(CURDIR)/draken/ops/kernels/function_json_validate.cpp \
	$(CURDIR)/draken/core/frame_arena.cpp \
	$(CURDIR)/third_party/crypto/md5.cpp \
	$(CURDIR)/third_party/crypto/sha1.cpp \
	$(CURDIR)/third_party/crypto/sha2.cpp \
	$(CURDIR)/third_party/crypto/sha512.cpp \
	$(CURDIR)/draken/simd/simd_hash.cpp \
	$(CURDIR)/draken/simd/simd_env.cpp \
	$(CURDIR)/draken/simd/cpu_features.cpp

# tyran's compiler and the RE2 parser it uses, for the kernel tests that need a compiled
# pattern. Mirrors tyran_extensions in build_common.py - keep them in step.
TYRAN_COMPILER_SRCS := \
	$(CURDIR)/tyran/src/compile.cpp \
	$(addprefix $(CURDIR)/third_party/re2/re2/,parse.cc regexp.cc simplify.cc tostring.cc \
	  perl_groups.cc unicode_casefold.cc unicode_groups.cc stringpiece.cc) \
	$(addprefix $(CURDIR)/third_party/re2/util/,rune.cc strutil.cc)

# C (not C++) TUs. The vendored mabel codecs are C99 and do NOT compile as C++
# (designated initializers, char-array init rules), so they get their own pass
# with a C compiler — the same split setuptools does for them in the real build.
DRAKEN_KERNEL_C_SRCS := \
	$(CURDIR)/third_party/mabel/base16/_base16.c \
	$(CURDIR)/third_party/mabel/base64/_base64.c \
	$(CURDIR)/third_party/mabel/base64/_base64_dispatch.c \
	$(CURDIR)/third_party/mabel/base64/_base64_neon.c \
	$(CURDIR)/third_party/mabel/base64/_base64_avx2.c \
	$(CURDIR)/third_party/mabel/base64/_base64_rvv.c \
	$(CURDIR)/third_party/mabel/base85/_base85.c \
	$(CURDIR)/third_party/ulfjack/ryu/d2fixed.c \
	$(CURDIR)/third_party/yyjson/src/yyjson.c

DRAKEN_KERNEL_INCLUDES := \
	-I$(CURDIR) \
	-I$(CURDIR)/src/cpp \
	-I$(CURDIR)/third_party/ankerl \
	-I$(CURDIR)/draken \
	-I$(CURDIR)/draken/core \
	-I$(CURDIR)/draken/simd \
	-I$(CURDIR)/tyran/include \
	-I$(CURDIR)/third_party/boost_math \
	-I$(CURDIR)/third_party/cyan4973 \
	-I$(CURDIR)/third_party/utf8h \
	-I$(CURDIR)/third_party/mabel \
	-I$(CURDIR)/third_party/mabel/base16 \
	-I$(CURDIR)/third_party/mabel/base64 \
	-I$(CURDIR)/third_party/mabel/base85 \
	-I$(CURDIR)/third_party/mabel/carchar \
	-I$(CURDIR)/third_party/mabel/parvi \
	-I$(CURDIR)/third_party/crypto \
	-I$(CURDIR)/third_party/pcg \
	-I$(CURDIR)/third_party/fastfloat \
	-I$(CURDIR)/third_party/fastfloat/fast_float \
	-I$(CURDIR)/third_party/ulfjack/ryu \
	-I$(CURDIR)/third_party/yyjson/src \
	-I$(CURDIR)/third_party/usearch/fp16/include \
	-I$(CURDIR)/third_party/tdigest-c/src

# JSON_BENCH_ARGS is passed straight through, e.g.
#   make json-extract-bench JSON_BENCH_ARGS="--rows 500000 --csv /tmp/je.csv --label after"
JSON_BENCH_ARGS ?=
JSON_BENCH_DIR := $(NATIVE_TEST_DIR)/json-extract-bench

json-extract-bench: ## Build + run the draken `->`/`->>` kernel microbenchmark (JSON_BENCH_ARGS="...")
	$(call print_blue,"Building JSON extraction microbenchmark...")
	@mkdir -p $(JSON_BENCH_DIR)
	@cd $(JSON_BENCH_DIR) && \
	  clang -std=c11 -O3 -w $(DRAKEN_KERNEL_INCLUDES) -c $(DRAKEN_KERNEL_C_SRCS)
	@cd $(JSON_BENCH_DIR) && \
	  clang++ -std=c++20 -O3 -w $(DRAKEN_KERNEL_INCLUDES) \
	    $(CURDIR)/draken/ops/kernels/json_extract_bench.cpp \
	    $(DRAKEN_KERNEL_SRCS) \
	    $(JSON_BENCH_DIR)/*.o \
	    -o json_extract_bench
	@cd $(CURDIR) && $(JSON_BENCH_DIR)/json_extract_bench $(JSON_BENCH_ARGS)

# JSON_VALIDATE_BENCH_ARGS is passed straight through, e.g.
#   make json-validate-bench JSON_VALIDATE_BENCH_ARGS="--shape object --trunc 0,10"
JSON_VALIDATE_BENCH_ARGS ?=
JSON_VALIDATE_BENCH_DIR := $(NATIVE_TEST_DIR)/json-validate-bench

json-validate-bench: ## Build + run the draken `IS [NOT] JSON` kernel microbenchmark (JSON_VALIDATE_BENCH_ARGS="...")
	$(call print_blue,"Building IS JSON microbenchmark...")
	@mkdir -p $(JSON_VALIDATE_BENCH_DIR)
	@clang -std=c11 -O3 -w -I$(CURDIR)/third_party/yyjson/src \
	    -c $(CURDIR)/third_party/yyjson/src/yyjson.c -o $(JSON_VALIDATE_BENCH_DIR)/yyjson.o
	@clang++ -std=c++20 -O3 -w $(DRAKEN_KERNEL_INCLUDES) \
	    $(CURDIR)/draken/ops/kernels/json_validate_bench.cpp \
	    $(CURDIR)/draken/ops/kernels/function_json_validate.cpp \
	    $(CURDIR)/draken/core/vector_alloc.cpp \
	    $(CURDIR)/draken/core/mem_account.cpp \
	    $(CURDIR)/draken/core/slab_pool.cpp \
	    $(CURDIR)/draken/ops/kernels/error_handling.cpp \
	    $(JSON_VALIDATE_BENCH_DIR)/yyjson.o \
	    -o $(JSON_VALIDATE_BENCH_DIR)/json_validate_bench
	@cd $(CURDIR) && $(JSON_VALIDATE_BENCH_DIR)/json_validate_bench $(JSON_VALIDATE_BENCH_ARGS)

# === Benchmark mirrors (rugo parquet) ===
#
# The local suites (tpch, ssb, tpcds, job, h2o) run on a MIRROR of their parquet
# source, never on the source itself: the source's layout is whatever its
# generator produced, so a mirror built by our own writer is what makes runs
# comparable over time. Skene is benchmarked by clickbench-skene alone; every
# suite that does not name a format reads this mirror. ($(1) source dir, $(2)
# mirror dir, one sub-directory per table in both):
#
#  - mirror_rugo  — (architect, 2026-10-18). Each table streamed
#    through rugo's parquet writer with every setting spelled out so a writer
#    default change cannot silently change the corpus: zstd, storage profile, 65,536-row row
#    groups, column-major blocks of 4, files closed at 4 GiB. STREAMING repack (--file-bytes), not the per-file
#    rewrite: that one decodes a whole source file in memory and ran a 15 GB
#    box out of memory on H2O medium. Measured on the x86 box 2026-10-18,
#    rugo parquet vs skene lz4: TPC-H SF1 0.79x, SF10 0.82x, JOB 0.61x, H2O
#    medium 1.27x (two ~100M-row-output queries).
#    The stamp .rugo-vN is bumped when the writer changes what a mirror holds
#    (v1 = DECIMAL dictionary encoding, commit 1fdadfc4; v2 = 16-byte string
#    bounds, NDV without blooms, file-level `rugo.ndv.<column>`, encoding_stats
#    and size_statistics, 2026-10-23; v3 = file-level `rugo.mcv.<column>` most
#    frequent values, 2026-11-07; v4 = storage profile, 2026-12-27), so a mirror written by an older writer
#    regenerates instead of being benchmarked.
#
# It gates on a completion stamp outside the mirror, not on the directory: an
# interrupted build leaves a partial tree that `test -d` would accept, silently
# benchmarking a fraction of the dataset.
define mirror_rugo
	@test -f $(2).rugo-v4 || { \
		rm -rf $(2) && \
		for t in $$(cd $(1) && ls -d */ | tr -d /); do \
			$(PYTHON) dev/rewrite_parquet_layout.py $(1)/$$t $(2)/$$t \
				--rows 65536 --block 4 --compression zstd --profile storage --file-bytes 4294967296 || exit 1; \
		done && \
		touch $(2).rugo-v4; \
	}
endef

# === TPC-H (rugo parquet mirror, DuckDB-calibrated) ===
#
# Three scales, one body: `make tpch-sf1`, `make tpch-sf10`, `make tpch-sf100`
# on the rugo parquet mirror.
# `make tpch` stays as an alias for tpch-sf10 — that is the scale every number
# in docs/ and the M4 design notes was quoted at. Those numbers were taken on
# the skene mirror, so a new tpch-sf10 number does not compare with them.
#
# The plain-parquet variant (the old `tpch` body, the generator's own files)
# was removed 2026-08-16 and stays removed: the mirror is the artifact.
#
# Every scale passes the same three gates before a query runs:
#
#  1. PARQUET SOURCE. testdata/tpch_<sf> is not vendored (SF100 alone is ~39GB)
#     and has no in-tree generator: every scale here was produced out-of-band by
#     tpchgen-cli (github.com/clflushopt/tpchgen-rs, `cargo install tpchgen-cli`)
#     with `--parts 16`. The 16-numbered-files-per-table layout (nation/region
#     on part .1 only) is tpchgen-cli's convention, not ours, so the gate
#     reproduces it with the same tool and flags rather than a from-scratch
#     writer that would lay the files out differently. The parquet is an
#     intermediate; the mirror below is the benchmark artifact.
#
#  2. MIRROR (mirror_rugo above), gated on its writer-version stamp.
#
#  3. DUCKDB BASELINE. duckdb/results.sf<sf>.json is what the runner compares
#     against, for time AND for result shape — the shape check is the only
#     correctness gate this suite has. Running without a baseline silently
#     downgrades the benchmark to "some numbers", so a missing one is a hard
#     stop naming the target that makes it, never a warning.
#
# The baselines are regenerated by the matching tpch-sf<sf>-duckdb targets, kept
# separate because calibration is slow and machine-dependent.

define tpch_suite
	@test -d testdata/tpch_$(1) || command -v tpchgen-cli >/dev/null 2>&1 || { \
		echo "ERROR: testdata/tpch_$(1) not found and tpchgen-cli is not on PATH"; \
		echo "       install it with:  cargo install tpchgen-cli"; \
		exit 1; \
	}
	@test -d testdata/tpch_$(1) || { \
		echo "Generating testdata/tpch_$(1) (SF$(1)) via tpchgen-cli..."; \
		tpchgen-cli -s $(1) --format parquet --parts 16 --output-dir testdata/tpch_$(1); \
	}
	$(call mirror_rugo,testdata/tpch_$(1),testdata/tpch_$(1)_rugo)
	@test -s tests/performance/tpch/duckdb/results.sf$(1).json || { \
		echo "ERROR: no DuckDB baseline at tests/performance/tpch/duckdb/results.sf$(1).json"; \
		echo "       the suite compares timings AND result shapes against it — generate it with:"; \
		echo "         make tpch-sf$(1)-duckdb"; \
		exit 1; \
	}
	@clear || true
	@env $(BENCH_ENV) $(PYTHON) tests/performance/tpch/runner.py --scale $(1) --variant rugo
endef

tpch-sf1: ## Run TPC-H SF1 vs DuckDB on the rugo-written parquet mirror (fast iteration; planning is ~19% of the work at this scale)
	$(call print_blue,Running TPC-H SF1 benchmark vs DuckDB (rugo parquet)...)
	$(call tpch_suite,1)

tpch-sf10: ## Run TPC-H SF10 vs DuckDB on the rugo-written parquet mirror (the quoted scale)
	$(call print_blue,Running TPC-H SF10 benchmark vs DuckDB (rugo parquet)...)
	$(call tpch_suite,10)

tpch-sf100: ## Run TPC-H SF100 vs DuckDB on the rugo-written parquet mirror (generates the ~39GB parquet source on first run)
	$(call print_blue,Running TPC-H SF100 benchmark vs DuckDB (rugo parquet)...)
	$(call tpch_suite,100)

tpch: tpch-sf10 ## Alias for tpch-sf10 (the scale docs/ and the design notes quote)

tpch-sf1-duckdb: ## Re-run the DuckDB SF1 calibration (regenerates duckdb/results.sf1.json)
	@$(PYTHON) tests/performance/tpch/duckdb/runner.py --scale 1

tpch-sf10-duckdb: ## Re-run the DuckDB SF10 calibration (regenerates duckdb/results.sf10.json)
	@$(PYTHON) tests/performance/tpch/duckdb/runner.py --scale 10

tpch-sf100-duckdb: ## Re-run the DuckDB SF100 calibration (regenerates duckdb/results.sf100.json)
	@$(PYTHON) tests/performance/tpch/duckdb/runner.py --scale 100

.PHONY: tpch tpch-sf1 tpch-sf10 tpch-sf100 \
	tpch-sf1-duckdb tpch-sf10-duckdb tpch-sf100-duckdb

# === Star Schema Benchmark (rugo parquet mirror, DuckDB-calibrated) ===
#
# `make ssb-sf1`, `make ssb-sf10`, `make ssb-sf100` on the rugo parquet mirror.
# SSB is NOT TPC-H data: it has
# its own generator (eyalroz/ssb-dbgen, pinned in dev/ssb_generate.py, built under
# scratch/ssb — needs cmake + a C compiler) and its own tables (lineorder,
# customer, supplier, part, date). Same shape as the tpch_suite above:
#  1. testdata/ssb_<sf>            parquet source, generated on first run.
#  2. testdata/ssb_<sf>_rugo       rugo parquet mirror (mirror_rugo), built from (1).
#  3. DuckDB baseline              tests/performance/ssb/duckdb/results.sf<sf>.json,
#                                  regenerated by `make ssb-sf<sf>-duckdb` (parquet).
define ssb_suite
	@test -d testdata/ssb_$(1) || { \
		echo "Generating testdata/ssb_$(1) (SF$(1)) via ssb-dbgen..."; \
		$(PYTHON) dev/ssb_generate.py $(1); \
	}
	$(call mirror_rugo,testdata/ssb_$(1),testdata/ssb_$(1)_rugo)
	@test -s tests/performance/ssb/duckdb/results.sf$(1).json || { \
		echo "ERROR: no DuckDB baseline at tests/performance/ssb/duckdb/results.sf$(1).json"; \
		echo "       the suite compares timings AND result shapes against it — generate it with:"; \
		echo "         make ssb-sf$(1)-duckdb"; \
		exit 1; \
	}
	@env $(BENCH_ENV) $(PYTHON) tests/performance/ssb/runner.py --scale $(1) --variant rugo
endef

ssb-sf1: ## Run SSB SF1 vs DuckDB on the rugo-written parquet mirror
	$(call print_blue,Running SSB SF1 benchmark vs DuckDB (rugo parquet)...)
	$(call ssb_suite,1)

ssb-sf10: ## Run SSB SF10 vs DuckDB on the rugo-written parquet mirror
	$(call print_blue,Running SSB SF10 benchmark vs DuckDB (rugo parquet)...)
	$(call ssb_suite,10)

ssb-sf100: ## Run SSB SF100 vs DuckDB on the rugo-written parquet mirror (generates ~600M lineorder rows on first run)
	$(call print_blue,Running SSB SF100 benchmark vs DuckDB (rugo parquet)...)
	$(call ssb_suite,100)

ssb-sf1-duckdb: ## Re-run the DuckDB SSB SF1 calibration on the parquet source
	@test -d testdata/ssb_1 || $(PYTHON) dev/ssb_generate.py 1
	@$(PYTHON) tests/performance/ssb/duckdb/runner.py --scale 1

ssb-sf10-duckdb: ## Re-run the DuckDB SSB SF10 calibration on the parquet source
	@test -d testdata/ssb_10 || $(PYTHON) dev/ssb_generate.py 10
	@$(PYTHON) tests/performance/ssb/duckdb/runner.py --scale 10

ssb-sf100-duckdb: ## Re-run the DuckDB SSB SF100 calibration on the parquet source
	@test -d testdata/ssb_100 || $(PYTHON) dev/ssb_generate.py 100
	@$(PYTHON) tests/performance/ssb/duckdb/runner.py --scale 100

.PHONY: ssb-sf1 ssb-sf10 ssb-sf100 \
	ssb-sf1-duckdb ssb-sf10-duckdb ssb-sf100-duckdb

b: check-python
	@clear || true
	@env $(BENCH_PRELOAD) $(PYTHON) scratch/brace.py

g:
	@$(PYTHON) tests/groupby_combo_generator_resilient.py --config tests/groupby_combo_tests_config.json

gv:
	@$(PYTHON) tests/groupby_combo_generator_resilient.py --config tests/groupby_combo_tests_config.json --verbose

go:
	@$(PYTHON) tests/groupby_combo_generator_resilient.py --config tests/groupby_combo_tests_config.json --output /tmp/groupby_results.json

clickbench-rugo:
	@clear || true
	@$(PYTHON) -c "import sys; print(f'Running ClickBench on Python {sys.version.split()[0]}  (GIL enabled: {sys._is_gil_enabled()})')"
	@env $(BENCH_ENV) $(PYTHON) tests/performance/clickbench/opteryx/runner.py

clickbench-rugo-extended: ## Run ClickBench on the rugo 262k mirror with the 15 queries proposed in ClickHouse/ClickBench#1489 appended (Q43-Q57; Q54/Q55 need an exact percentile we do not have, and fail)
	@clear || true
	@$(PYTHON) -c "import sys; print(f'Running ClickBench (extended) on Python {sys.version.split()[0]}  (GIL enabled: {sys._is_gil_enabled()})')"
	@env $(BENCH_ENV) $(PYTHON) tests/performance/clickbench/opteryx/runner.py --extended

clickbench-canon: ## Run ClickBench on the upstream 100-file split (scratch/hits) instead of the rugo 262k mirror
	@clear || true
	@$(PYTHON) -c "import sys; print(f'Running ClickBench (canon) on Python {sys.version.split()[0]}  (GIL enabled: {sys._is_gil_enabled()})')"
	@env $(BENCH_ENV) $(PYTHON) tests/performance/clickbench/opteryx/runner.py --variant canon

clickbench-canon-single: ## Run ClickBench on upstream's single hits.parquet (downloads 14 GiB to scratch/hits_single on first run)
	@# Downloaded to a .partial name and renamed only on success, so an
	@# interrupted download is never mistaken for the dataset.
	@test -f scratch/hits_single/hits.parquet || { mkdir -p scratch/hits_single && curl -fL --retry 3 -o scratch/hits_single/hits.parquet.partial https://datasets.clickhouse.com/hits_compatible/hits.parquet && mv scratch/hits_single/hits.parquet.partial scratch/hits_single/hits.parquet; }
	@clear || true
	@$(PYTHON) -c "import sys; print(f'Running ClickBench (canon single) on Python {sys.version.split()[0]}  (GIL enabled: {sys._is_gil_enabled()})')"
	@env $(BENCH_ENV) $(PYTHON) tests/performance/clickbench/opteryx/runner.py --variant canon-single

clickbench-skene: ## Run ClickBench on the skene mirror of the dataset (generates scratch/hits_skene, lz4 (performance posture), from scratch/hits_rugo_262k on first run)
	$(call print_blue,"Running ClickBench benchmark on skene...")
	@# Gate on a completion stamp, not on the directory: an interrupted conversion
	@# leaves a partial tree that `test -d` would accept, silently benchmarking a
	@# fraction of the dataset. The stamp lives outside the dataset dir so it can
	@# never trip the single-format manifest check. Re-running the converter over
	@# an existing tree is idempotent (deterministic output filenames).
	@#
	@# The `lz4` argument is NOT optional, and it is NOT what a deployed dataset
	@# uses. It is WriteOptions::for_fast_reads — the LOCAL BENCHMARK posture.
	@# Dropping it rebuilds an UNCOMPRESSED mirror into the same path and nothing
	@# downstream would say so; the suite would report a different number for a
	@# dataset nobody knew had changed.
	@#
	@# ⛔ THE PARQUET/SKENE CODEC GAP IS INTENTIONAL. The parquet corpora are
	@# written in the STORAGE posture (zstd, per-type level, 95% keep floor) and
	@# these skene mirrors in the PERFORMANCE posture (lz4). That asymmetry is a
	@# deliberate decision (architect, 2026-08-11), not drift:
	@#
	@#   - Deployed data is read REMOTELY, where bytes dominate. At ~64 MB/s
	@#     achieved on the 1 Gbps Cloud Run link, zstd-7 beats lz4 by 1.39x on
	@#     total time, and lz4 only overtakes it above ~1.25 GB/s (10 Gbps) —
	@#     an order of magnitude away. So deployed data takes for_storage().
	@#   - These mirrors are read LOCALLY off NVMe, where the pipe is not the
	@#     bottleneck and decompression is pure cost. Measured on TPC-H SF10,
	@#     interleaved, min of 3: lz4 6041ms vs zstd-7 7153ms — 1.1s, 16%.
	@#
	@# ⛔ Because of that split, a skene number here and a parquet number from
	@# `make clickbench` are NOT a like-for-like format comparison: they are
	@# different codecs by design. Comparing them measures the codec choice as
	@# much as the format. Say which posture any quoted figure came from.
	@#
	@# The stamp is named for the FORMAT VERSION the mirror was written at, not
	@# just for "converted". A mirror written before row groups were packed into
	@# files is a different set of objects under different names, so the old
	@# stamp must not satisfy this gate and the old tree must go — otherwise the
	@# converter refuses and the benchmark never runs.
	@test -f scratch/hits_skene.skene-v3 || { rm -rf scratch/hits_skene scratch/hits_skene.converted && $(PYTHON) dev/parquet_to_skene.py scratch/hits_rugo_262k scratch/hits_skene lz4 && touch scratch/hits_skene.skene-v3; }
	@clear || true
	@$(PYTHON) -c "import sys; print(f'Running ClickBench (skene) on Python {sys.version.split()[0]}  (GIL enabled: {sys._is_gil_enabled()})')"
	@env $(BENCH_ENV) $(PYTHON) tests/performance/clickbench/opteryx/runner.py --variant skene

clickbench-json: ## Run ClickBench on upstream's hits.json.gz split into 100 x 1M-row zstd shards (downloads 22 GiB to scratch/hits.json.gz, splits to scratch/hits_json on first run)
	@# Download to .partial and rename only on success, so an interrupted download
	@# never looks complete. The split is dev/clickbench/split_hits_json.sh — the
	@# same script a ClickBench submission's load step would run; it writes
	@# scratch/hits_json only on success.
	@test -f scratch/hits.json.gz || { curl -fL --retry 3 -o scratch/hits.json.gz.partial https://datasets.clickhouse.com/hits_compatible/hits.json.gz && mv scratch/hits.json.gz.partial scratch/hits.json.gz; }
	@test -d scratch/hits_json || dev/clickbench/split_hits_json.sh scratch/hits.json.gz scratch/hits_json
	@clear || true
	@$(PYTHON) -c "import sys; print(f'Running ClickBench (json) on Python {sys.version.split()[0]}  (GIL enabled: {sys._is_gil_enabled()})')"
	@env $(BENCH_ENV) $(PYTHON) tests/performance/clickbench/opteryx/runner.py --variant json --iterations 3

clickbench-avro: ## Run ClickBench through READ_AVRO over the rugo split converted to 1M-row deflate Avro shards by rugo's writer (converts scratch/hits_rugo_262k to scratch/hits_avro on first run)
	@# Avro is reachable only through READ_AVRO, never as a stored dataset, so the
	@# runner's `avro` variant rewrites each query's relation to
	@# READ_AVRO('scratch/hits_avro/*.avro'). Its ratio column is ClickHouse local
	@# reading the SAME Avro files (`make clickbench-clickhouse-avro`,
	@# clickhouse/results.local.avro.json, best try) - engine against engine; no
	@# ratio column until that has been run.
	@#
	@# Gated on a stamp naming the codec and converter version, not on the
	@# directory: the converter writes <dir>.partial and renames it only when every
	@# source row is accounted for, and a mirror written another way (another
	@# codec, block size or shard size) must not satisfy the gate. Changing any of
	@# those in dev/clickbench/parquet_to_avro.py means bumping the stamp.
	@# 2026-10-16: shards written by rugo.avro.write_avro (stamp deflate-rugo-v1). The
	@# earlier fastavro shards (64,000-byte blocks, the JVM default) were deleted; the
	@# converter's `fastavro` writer rebuilds them. ClickHouse's ratio
	@# (results.local.avro.json) was measured on those, not on these.
	@test -f scratch/hits_avro.deflate-rugo-v1 || { rm -rf scratch/hits_avro scratch/hits_avro.partial && $(PYTHON) dev/clickbench/parquet_to_avro.py scratch/hits_rugo_262k scratch/hits_avro deflate rugo && touch scratch/hits_avro.deflate-rugo-v1; }
	@clear || true
	@$(PYTHON) -c "import sys; print(f'Running ClickBench (avro) on Python {sys.version.split()[0]}  (GIL enabled: {sys._is_gil_enabled()})')"
	@env $(BENCH_ENV) $(PYTHON) tests/performance/clickbench/opteryx/runner.py --variant avro

clickbench-orc: ## Run ClickBench through READ_ORC over the rugo split converted to 1M-row zstd ORC shards by pyarrow.orc (converts scratch/hits_rugo_262k to scratch/hits_orc on first run)
	@# ORC is reachable here only through READ_ORC (it is not a stored-dataset format
	@# for the benchmark), so the runner's `orc` variant rewrites each query's relation
	@# to READ_ORC('scratch/hits_orc/*.orc'). The files are written by pyarrow.orc - the
	@# Apache ORC C++ library, an independent writer, so this reads what a Hive / Spark
	@# pipeline's ORC looks like, not our own idea of it. pyarrow is a dev tool here
	@# (dev/clickbench/parquet_to_orc.py); the engine imports none of it. Its ratio
	@# column is ClickHouse local reading the SAME ORC files (`make
	@# clickbench-clickhouse-orc`, clickhouse/results.local.orc.json, best try); no
	@# ratio column until that has been run - never the parquet baseline.
	@#
	@# Gated on a stamp naming the codec and converter version, not on the directory:
	@# the converter writes <dir>.partial and renames it only when every source row
	@# is accounted for, and a mirror written another way (another codec, stripe or
	@# shard size) must not satisfy the gate. Changing any of those in
	@# dev/clickbench/parquet_to_orc.py means bumping the stamp.
	@test -f scratch/hits_orc.zstd-pyarrow-v1 || { rm -rf scratch/hits_orc scratch/hits_orc.partial && $(PYTHON) dev/clickbench/parquet_to_orc.py scratch/hits_rugo_262k scratch/hits_orc zstd && touch scratch/hits_orc.zstd-pyarrow-v1; }
	@clear || true
	@$(PYTHON) -c "import sys; print(f'Running ClickBench (orc) on Python {sys.version.split()[0]}  (GIL enabled: {sys._is_gil_enabled()})')"
	@env $(BENCH_ENV) $(PYTHON) tests/performance/clickbench/opteryx/runner.py --variant orc

clickbench-vortex: ## Run ClickBench on the rugo split converted to Vortex by the reference writer (converts scratch/hits_rugo_262k to scratch/hits_vortex on first run)
	@# Vortex is a stored dataset here, as parquet is (docs/VORTEX_FORMAT_PROPOSAL.md: the
	@# Parquet pattern), so the runner reads scratch.hits_vortex by name. The files are
	@# written by vortex-data - the reference Rust writer, pinned in tests/requirements.txt -
	@# at its default settings, one file per source file, as ClickBench's partitioned Vortex
	@# entries do: what DataFusion / DuckDB / ClickHouse read, not our own writer's output.
	@# vortex-data and pyarrow are dev tools here (dev/clickbench/parquet_to_vortex.py); the
	@# engine imports neither. The ratio column is Opteryx's own newest run of the rugo
	@# parquet split the files came from (`make clickbench-rugo`), the same rows: the
	@# Vortex reader's acceptance measure (D10).
	@#
	@# Until the engine has a Vortex scan, every query fails with "... is VORTEX, which
	@# has no scan reader" - by design, never a fallback to the parquet split.
	@#
	@# Gated on a stamp naming the writer version, not on the directory: the converter
	@# writes <dir>.partial and renames it only when every source row is in a written,
	@# read-back file. A new vortex-data pin means a new stamp (its default writer changes).
	@test -f scratch/hits_vortex.vortex-data-0.97.0-default-v1 || { rm -rf scratch/hits_vortex scratch/hits_vortex.partial && $(PYTHON) dev/clickbench/parquet_to_vortex.py scratch/hits_rugo_262k scratch/hits_vortex && touch scratch/hits_vortex.vortex-data-0.97.0-default-v1; }
	@clear || true
	@$(PYTHON) -c "import sys; print(f'Running ClickBench (vortex) on Python {sys.version.split()[0]}  (GIL enabled: {sys._is_gil_enabled()})')"
	@env $(BENCH_ENV) $(PYTHON) tests/performance/clickbench/opteryx/runner.py --variant vortex

clickbench-iceberg: ## Run ClickBench on a local Iceberg table written by Opteryx from the upstream split (builds scratch/hits_iceberg from scratch/hits on first run)
	@# The ClickBench `opteryx-iceberg` entry's own create.sql + insert.sql
	@# (dev/clickbench/build_iceberg_local.py), so the data files, manifests and
	@# manifest lists are Opteryx's, as on the c6a - but on a sqlite catalog and local
	@# files, so no catalog server, object store or network is measured. Gated on a
	@# stamp: the build fails (and removes its directory) unless the row count matches.
	@test -f scratch/hits_iceberg.entry-v1 || { rm -rf scratch/hits_iceberg && $(PYTHON) dev/clickbench/build_iceberg_local.py && touch scratch/hits_iceberg.entry-v1; }
	@clear || true
	@$(PYTHON) -c "import sys; print(f'Running ClickBench (iceberg) on Python {sys.version.split()[0]}  (GIL enabled: {sys._is_gil_enabled()})')"
	@env $(BENCH_ENV) $(PYTHON) tests/performance/clickbench/opteryx/runner.py --variant iceberg

clickbench-profile: ## ClickBench + per-operator self-time profile (where the time goes)
	@clear || true
	@$(PYTHON) tests/performance/clickbench/opteryx/runner.py --profile

# Interleaved Opteryx-vs-DuckDB A/B in ONE process on the SAME files: O D, GAP, D O,
# GAP, next query; the whole sweep LOOPS times (even; starting order alternates per
# loop). Exit status is the assertion (upper 95% bound of geomean opteryx/duckdb
# <= MAX_RATIO, no errors). Override e.g.
#   make clickbench-interleave LOOPS=6 MAX_RATIO=1.0 GAP=3 QUERIES=5,9,17 DATA=scratch/hits
LOOPS ?= 4
GAP ?= 5
MAX_RATIO ?= 1.05
QUERIES ?=
DATA ?=
clickbench-interleave: ## Interleaved Opteryx vs DuckDB ClickBench (O,D / D,O per query); fails if opteryx is slower than MAX_RATIO
	@env $(BENCH_ENV) $(PYTHON) tests/performance/clickbench/interleave.py --loops $(LOOPS) --gap $(GAP) --max-ratio $(MAX_RATIO) $(if $(QUERIES),--queries $(QUERIES),) $(if $(DATA),--data $(DATA),)

clickbench-duckdb: ## Re-run DuckDB ClickBench calibration (regenerates duckdb/results.local.json)
	@$(PYTHON) tests/performance/clickbench/duckdb/runner.py

clickbench-duckdb-extended: ## DuckDB ClickBench calibration with the 15 ClickBench#1489 queries appended (regenerates duckdb/results.local.extended.json, the baseline for clickbench-rugo-extended)
	@$(PYTHON) tests/performance/clickbench/duckdb/runner.py --extended

clickbench-duckdb-avro: ## DuckDB (avro extension) over the clickbench-avro shards (regenerates duckdb/results.local.avro.json; run `make clickbench-avro` first to build scratch/hits_avro)
	@test -f scratch/hits_avro.deflate-rugo-v1 || { echo "scratch/hits_avro is not built - run make clickbench-avro first" >&2; exit 1; }
	@$(PYTHON) tests/performance/clickbench/duckdb/runner.py --avro-dir scratch/hits_avro

clickbench-duckdb-aistor-canon-split-10: ## DuckDB (iceberg_scan) over AIStor clickbench.hits_canon_split_10 - the same table as clickbench-aistor-canon-split-10 (regenerates duckdb/results.aistor.hits_canon_split_10.json)
	@$(PYTHON) tests/performance/clickbench/duckdb/runner.py --aistor-table hits_canon_split_10

clickbench-duckdb-aistor-rugo-split-10: ## DuckDB (iceberg_scan) over AIStor clickbench.hits_rugo_typed_split_10 - the same table as clickbench-aistor-rugo-split-10 (regenerates duckdb/results.aistor.hits_rugo_typed_split_10.json)
	@$(PYTHON) tests/performance/clickbench/duckdb/runner.py --aistor-table hits_rugo_typed_split_10

clickbench-duckdb-iceberg: ## DuckDB (iceberg_scan) over the local Iceberg table clickbench-iceberg builds - the same table (regenerates duckdb/results.local.iceberg.json; run `make clickbench-iceberg` first)
	@test -f scratch/hits_iceberg.entry-v1 || { echo "scratch/hits_iceberg is not built - run make clickbench-iceberg first" >&2; exit 1; }
	@$(PYTHON) tests/performance/clickbench/duckdb/runner.py --local-iceberg

.PHONY: clickbench-duckdb-aistor-canon-split-10 clickbench-duckdb-aistor-rugo-split-10 clickbench-duckdb-iceberg

CLICKHOUSE ?= scratch/clickhouse/clickhouse
clickbench-clickhouse-avro: ## ClickHouse local over the clickbench-avro shards, 1 try per query (writes clickhouse/results.local.avro.json; needs a clickhouse binary at CLICKHOUSE and scratch/hits_avro built by make clickbench-avro)
	@test -f scratch/hits_avro.deflate-rugo-v1 || { echo "scratch/hits_avro is not built - run make clickbench-avro first" >&2; exit 1; }
	@test -x $(CLICKHOUSE) || { echo "no clickhouse binary at $(CLICKHOUSE) (set CLICKHOUSE=...)" >&2; exit 1; }
	@$(PYTHON) tests/performance/clickbench/clickhouse/runner.py --binary $(CLICKHOUSE) --avro-dir scratch/hits_avro

clickbench-clickhouse-orc: ## ClickHouse local over the clickbench-orc shards, 1 try per query (writes clickhouse/results.local.orc.json; needs a clickhouse binary at CLICKHOUSE and scratch/hits_orc built by make clickbench-orc)
	@test -f scratch/hits_orc.zstd-pyarrow-v1 || { echo "scratch/hits_orc is not built - run make clickbench-orc first" >&2; exit 1; }
	@test -x $(CLICKHOUSE) || { echo "no clickhouse binary at $(CLICKHOUSE) (set CLICKHOUSE=...)" >&2; exit 1; }
	@$(PYTHON) tests/performance/clickbench/clickhouse/runner.py --binary $(CLICKHOUSE) --orc-dir scratch/hits_orc

clickbench-odata: ## ClickBench against opteryx.app as OData reads of benchmarks.clickbench.q_00..q_42 (writes odata/results.local.json; CLIENT_ID/CLIENT_SECRET from Vaultwarden via dev/secret_store.py)
	@$(PYTHON) tests/performance/clickbench/odata/runner.py

clickbench-sqlalchemy: ## ClickBench against opteryx.app via opteryx-sqlalchemy over the same views benchmarks.clickbench.q_00..q_42, ENGINE time per job (writes sqlalchemy/results.local.json; CLIENT_ID/CLIENT_SECRET from Vaultwarden)
	@$(PYTHON) tests/performance/clickbench/sqlalchemy/runner.py

# TPC-H on opteryx.app: views benchmarks.tpch_sf<N>.q_01..q_22 (dev/tpch/web_views.sql) over
# samples.tpch_sf<N>, N in 001 01 1 10 100 1000, e.g. `make tpch-sf10-odata`, `make tpch-sf10-sqlalchemy`.
# Same runners as clickbench-odata / clickbench-sqlalchemy; results.local.tpch_sf<N>.json beside each.
tpch-sf%-odata:
	@$(PYTHON) tests/performance/clickbench/odata/runner.py --collection tpch_sf$*

tpch-sf%-sqlalchemy:
	@$(PYTHON) tests/performance/clickbench/sqlalchemy/runner.py --collection tpch_sf$*

# Same 22 bodies on MotherDuck (database tpch_sf<N>, N in 001 01 1 10), ENGINE time from
# md_information_schema.recent_queries; MOTHERDUCK_TOKEN from Vaultwarden. First run per scale:
# `make tpch-sf10-motherduck MD_ARGS=--generate`. Writes tpch/motherduck/results.local.sf<N>.json.
# Own uv env: MotherDuck refuses DuckDB 2.0 (latest supported 1.5.6), the shared env stays on 2.0.
tpch-sf%-motherduck:
	@uv run --no-project --python 3.14 --with duckdb==1.5.6 --with python-dotenv python tests/performance/tpch/motherduck/runner.py --scale $* $(MD_ARGS)

# TPC-H on Snowflake for comparison: SNOWFLAKE_SAMPLE_DATA.TPCH_SF<N> for 1 10 100 1000; 001 and 01 read
# OPTERYX_TPCH (loaded from testdata/ by tests/performance/tpch/snowflake/load.py), e.g. `make tpch-sf10-snowflake`.
# SNOWFLAKE_WAREHOUSE (default COMPUTE_WH); results.local.sf<N>.json.
tpch-sf%-snowflake:
	@$(PYTHON) tests/performance/tpch/snowflake/runner.py --scale $* --warehouse $(or $(SNOWFLAKE_WAREHOUSE),COMPUTE_WH) \
		--database $(if $(filter 001 01,$*),OPTERYX_TPCH,SNOWFLAKE_SAMPLE_DATA)

jsonbench: ## Run JSONBench (Bluesky NDJSON, zstd -1 shards) vs DuckDB via Opteryx SQL / READ_JSONL (JSONBENCH_SIZE=1|10|100, default 10)
	@clear || true
	@$(PYTHON) tests/performance/jsonbench/runner.py --size $(if $(JSONBENCH_SIZE),$(JSONBENCH_SIZE),10)

# === TPC-DS (rugo parquet mirror) ===
#
# Scale is in the target name — `make tpcds-sf1`, `make tpcds-sf001` — for the
# same reason it is on the TPC-H targets: a bare `tpcds` does not say which of
# the two datasets a quoted coverage number came from. The old spellings stay
# as aliases.
#
# Each of the 99 queries runs min-of-3 and is compared to the DuckDB baseline in
# tests/performance/tpcds/duckdb/results.sf<scale>.json, like the TPC-H and SSB
# targets; pass/fail/timeout coverage is reported alongside. (This was a
# coverage-only smoke suite while more than half the queries failed; the
# architect moved it to a performance suite 2026-10-22.) The baseline is
# regenerated by `make tpcds-sf<scale>-duckdb`.
#
# Gates, in order:
#
#  1. PARQUET SOURCE, generated via DuckDB's vendored dsdgen
#     (dev/tpcds/generate_data.py) rather than vendored: 24 tables as
#     <table>/data.parquet. Regenerate by removing testdata/tpcds_<sf>.
#
#  2. RUGO PARQUET MIRROR (mirror_rugo, see "Benchmark mirrors" above) — what
#     the suite actually reads, like every suite that does not name a format.
#     Skene is measured by clickbench-skene alone. The parquet source stays
#     reachable for comparison via
#     `python tests/performance/tpcds/runner.py --scale 1` (no --variant).

define tpcds_suite
	@test -d testdata/tpcds_$(1) || $(PYTHON) dev/tpcds/generate_data.py --scale $(1)
	$(call mirror_rugo,testdata/tpcds_$(1),testdata/tpcds_$(1)_rugo)
	@clear || true
	@env $(BENCH_ENV) $(PYTHON) tests/performance/tpcds/runner.py --scale $(1) --variant rugo
endef

tpcds-sf1: ## Run TPC-DS SF1 vs DuckDB on the rugo-written parquet mirror
	$(call print_blue,Running TPC-DS SF1 benchmark vs DuckDB...)
	$(call tpcds_suite,1)

tpcds-sf001: ## Run TPC-DS SF0.01 vs DuckDB on the rugo-written parquet mirror (fast iteration; label matches testdata/tpch_001)
	$(call print_blue,Running TPC-DS SF0.01 benchmark vs DuckDB...)
	$(call tpcds_suite,001)

tpcds: tpcds-sf1 ## Alias for tpcds-sf1

tpcds-001: tpcds-sf001 ## Alias for tpcds-sf001

tpcds-sf1-duckdb: ## Re-run the DuckDB TPC-DS SF1 calibration on the parquet source
	@test -d testdata/tpcds_1 || $(PYTHON) dev/tpcds/generate_data.py --scale 1
	@$(PYTHON) tests/performance/tpcds/duckdb/runner.py --scale 1

tpcds-sf001-duckdb: ## Re-run the DuckDB TPC-DS SF0.01 calibration on the parquet source
	@test -d testdata/tpcds_001 || $(PYTHON) dev/tpcds/generate_data.py --scale 001
	@$(PYTHON) tests/performance/tpcds/duckdb/runner.py --scale 001

tpcds-sf10-duckdb: ## Re-run the DuckDB TPC-DS SF10 calibration on the parquet source
	@test -d testdata/tpcds_10 || $(PYTHON) dev/tpcds/generate_data.py --scale 10
	@$(PYTHON) tests/performance/tpcds/duckdb/runner.py --scale 10

.PHONY: tpcds tpcds-001 tpcds-sf1 tpcds-sf001 tpcds-sf1-duckdb tpcds-sf001-duckdb tpcds-sf10-duckdb

jsonbench-10-jsonl: ## Run JSONBench 10m vs DuckDB over the decompressed .jsonl shards
	@clear || true
	@$(PYTHON) tests/performance/jsonbench/runner.py --size 10 --format jsonl

jsonbench-10-variant: ## Run JSONBench 10m over one shredded Parquet VARIANT column (the legal form), interleaved with DuckDB and answer-checked (loads testdata/_downloads/jsonbench/variant/10shards on first run)
	@# Stamped, not `test -d`: load.py rebuilds the directory from scratch, so an
	@# interrupted load leaves a partial one. Bump the stamp when load.py changes.
	@test -f testdata/_downloads/jsonbench/variant/10shards.sorted-v2 || { $(PYTHON) tests/performance/jsonbench/variant/load.py --size 10 && touch testdata/_downloads/jsonbench/variant/10shards.sorted-v2; }
	@clear || true
	@$(PYTHON) tests/performance/jsonbench/variant/runner.py --size 10

jsonbench-data: ## Fetch, decompress + zstd-recompress the JSONBench Bluesky dataset (JSONBENCH_SIZE=1|10|100, default 10)
	@$(PYTHON) tests/performance/jsonbench/fetch_data.py --size $(if $(JSONBENCH_SIZE),$(JSONBENCH_SIZE),10)

jsonbench-duckdb: ## Re-run DuckDB JSONBench calibration (regenerates duckdb/results.local.<N>m.json)
	@$(PYTHON) tests/performance/jsonbench/duckdb/runner.py --size $(if $(JSONBENCH_SIZE),$(JSONBENCH_SIZE),10)

dash: ## Run odata_dashboard benchmark vs DuckDB (real-world OData query-log shapes)
	@clear || true
	@env $(BENCH_ENV) $(PYTHON) tests/performance/odata_dashboard/runner.py

dash-duckdb: ## Re-run DuckDB odata_dashboard calibration (regenerates duckdb/results.local.json)
	@$(PYTHON) tests/performance/odata_dashboard/duckdb/runner.py

m4-sweep: ## M4 DOP-sweep gate: serial-parity at DOP=1 + scaling above (M4_DATASET=… M4_ITERS=…)
	@$(PYTHON) dev/m4_dop_sweep.py

tpch-bench: ## Run TPC-H performance benchmark (Opteryx)
	@clear || true
	@$(PYTHON) tests/performance/tpch/opteryx/runner.py

tpch-bench-duckdb: tpch-sf10-duckdb ## Alias for tpch-sf10-duckdb (the runner's default scale)

job: ## Run Join Order Benchmark (JOB) on the rugo-written parquet mirror (generates testdata/job_rugo from testdata/job on first run)
	$(call print_blue,"Running JOB on rugo parquet...")
	@# JOB does not stipulate a storage format — upstream ships the IMDB CSVs,
	@# not files — so the choice was always ours: rugo parquet by default (see
	@# "Benchmark mirrors" above). The weekly suite (mabel-dev/wrenchy-bench)
	@# still runs JOB on skene, so a laptop `make job` number does not compare
	@# with a CI number.
	$(call mirror_rugo,testdata/job,testdata/job_rugo)
	@clear || true
	@env $(BENCH_ENV) $(PYTHON) tests/performance/job/runner.py --variant rugo

job-duckdb: ## Re-run DuckDB JOB calibration (regenerates duckdb/results.json)
	@$(PYTHON) tests/performance/job/duckdb/runner.py

h2o: ## Run H2O db-benchmark on the rugo-written parquet mirror (groupby + join, medium; generates testdata/h2o_rugo on first run)
	$(call print_blue,"Running H2O on rugo parquet...")
	@# medium (1e8 rows), not small. At 1e7 rows small is 630MB, which sits
	@# entirely in page cache on any development machine — it measured compute
	@# with the storage layer removed, and is no longer benchmarked.
	@#
	@# rugo parquet for the same reason as `job` above: H2O ships a data
	@# GENERATOR, not files, so the storage format was always this repo's
	@# choice. H2O was the one suite where skene measured faster overall
	@# (g10/j5, ~100M-row outputs; 2026-10-18).
	@#
	@# The mirror is flat — testdata/h2o_rugo/<table> — because it is built at one size, so there is no size level to carry.
	@# The parquet tree keeps its testdata/h2o/<size>/<table> layout.
	@test -d testdata/h2o/medium || { echo "testdata/h2o/medium not found — generate it with: PYTHONPATH=. $(PYTHON) tests/performance/h2o/generate_data.py --size medium"; exit 1; }
	$(call mirror_rugo,testdata/h2o/medium,testdata/h2o_rugo)
	@clear || true
	@env $(BENCH_ENV) $(PYTHON) tests/performance/h2o/runner.py --variant rugo --size medium --workload both

h2o-duckdb: ## Re-run DuckDB H2O calibration (regenerates duckdb/results.<size>.json)
	@$(PYTHON) tests/performance/h2o/duckdb/runner.py --size medium --workload both

# ── Remote variants: the same suites against Iceberg tables on AIStor ─────────
#
# Workspace `aistor` -> the `benchmarks` warehouse on the AIStor box (AISTOR_* in
# .env; tests/performance/_common.py register_aistor_workspace). The tables are
# the PARQUET corpora the local targets are built from, registered as-is with
# pyiceberg's add_files - same files, same row groups - so a difference against a
# local `--variant parquet` run is the remote path. Skene has no Iceberg form
# (data files must be parquet/orc/avro), so there is no remote skene variant.
#
# Nothing is generated or uploaded here. A table missing from the catalog fails
# the run; it is never replaced by the local copy.

tpch-sf10-aistor: ## Run TPC-H SF10 vs DuckDB against the parquet source on AIStor (remote Iceberg)
	$(call print_blue,Running TPC-H SF10 benchmark vs DuckDB (AIStor)...)
	@test -s tests/performance/tpch/duckdb/results.sf10.json || { \
		echo "ERROR: no DuckDB baseline at tests/performance/tpch/duckdb/results.sf10.json"; \
		echo "       generate it with:  make tpch-sf10-duckdb"; \
		exit 1; \
	}
	@clear || true
	@env $(BENCH_ENV) $(PYTHON) tests/performance/tpch/runner.py --scale 10 --variant aistor

tpcds-sf10-aistor: ## Run TPC-DS SF10 against the parquet source on AIStor (300s/query; compared to the DuckDB sf10 baseline when present)
	$(call print_blue,Running TPC-DS SF10 benchmark (AIStor)...)
	@# 300s, not the runner's 30s default: at SF10 over high-latency storage the
	@# multi-fact-table queries (Q04/05/14/33/54/75/76/80) legitimately run past
	@# 30s, and a timeout records no time at all.
	@clear || true
	@$(PYTHON) tests/performance/tpcds/runner.py --scale 10 --variant aistor --timeout 300

clickbench-aistor-canon-split: ## Run ClickBench against upstream's 100-file split on AIStor (remote Iceberg)
	$(call print_blue,Running ClickBench on AIStor (canon split)...)
	@clear || true
	@env $(BENCH_ENV) $(PYTHON) tests/performance/clickbench/opteryx/runner.py --variant aistor-canon-split

clickbench-aistor-canon-single: ## Run ClickBench against upstream's single hits.parquet on AIStor (remote Iceberg)
	$(call print_blue,Running ClickBench on AIStor (canon single)...)
	@clear || true
	@env $(BENCH_ENV) $(PYTHON) tests/performance/clickbench/opteryx/runner.py --variant aistor-canon-single

clickbench-aistor-rugo-split: ## Run ClickBench against the rugo 262k-row-group split on AIStor (remote Iceberg)
	$(call print_blue,Running ClickBench on AIStor (rugo split)...)
	@clear || true
	@env $(BENCH_ENV) $(PYTHON) tests/performance/clickbench/opteryx/runner.py --variant aistor-rugo-split

h2o-aistor: ## Run H2O db-benchmark (groupby + join, medium) against the parquet tree on AIStor (remote Iceberg)
	$(call print_blue,"Running H2O on AIStor...")
	@clear || true
	@env $(BENCH_ENV) $(PYTHON) tests/performance/h2o/runner.py --variant aistor --size medium --workload both

job-aistor: ## Run Join Order Benchmark (JOB) against the parquet corpus on AIStor (remote Iceberg)
	$(call print_blue,"Running JOB on AIStor...")
	@clear || true
	@env $(BENCH_ENV) $(PYTHON) tests/performance/job/runner.py --variant aistor

# ── Quick remote variants: SF0.1-sized, for iteration in minutes ─────────────
#
# The full remote suites take hours. These carry the same shapes at about a
# tenth of the data:
# TPC-H/TPC-DS SF0.1 (testdata/tpch_01, tpcds_01), H2O small (1e7 rows), and
# ClickBench files hits_0..hits_9 of each split (10M rows, identical rows in
# both). JOB has no scale - its IMDB corpus is fixed - so it has no quick variant.
# Each is compared against a DuckDB baseline over the SAME rows.

tpch-sf01-aistor: ## Quick: TPC-H SF0.1 vs DuckDB on AIStor (remote Iceberg)
	$(call print_blue,Running TPC-H SF0.1 benchmark vs DuckDB (AIStor)...)
	@test -s tests/performance/tpch/duckdb/results.sf01.json || { \
		echo "ERROR: no DuckDB baseline at tests/performance/tpch/duckdb/results.sf01.json"; \
		echo "       generate it with:  $(PYTHON) tests/performance/tpch/duckdb/runner.py --scale 01"; \
		exit 1; \
	}
	@clear || true
	@env $(BENCH_ENV) $(PYTHON) tests/performance/tpch/runner.py --scale 01 --variant aistor

tpcds-sf01-aistor: ## Quick: TPC-DS SF0.1 on AIStor (compared to the DuckDB sf01 baseline when present)
	$(call print_blue,Running TPC-DS SF0.1 benchmark (AIStor)...)
	@clear || true
	@$(PYTHON) tests/performance/tpcds/runner.py --scale 01 --variant aistor

clickbench-aistor-canon-split-10: ## Quick: ClickBench on upstream's files hits_0..9 (10M rows) on AIStor
	$(call print_blue,Running ClickBench on AIStor (canon split, 10 files)...)
	@clear || true
	@env $(BENCH_ENV) $(PYTHON) tests/performance/clickbench/opteryx/runner.py --variant aistor-canon-split-10

clickbench-aistor-rugo-split-10: ## Quick: ClickBench on the rugo split's files hits_0..9 (10M rows) on AIStor
	$(call print_blue,Running ClickBench on AIStor (rugo split, 10 files)...)
	@clear || true
	@env $(BENCH_ENV) $(PYTHON) tests/performance/clickbench/opteryx/runner.py --variant aistor-rugo-split-10

h2o-small-aistor: ## Quick: H2O db-benchmark (groupby + join, small = 1e7 rows) on AIStor
	$(call print_blue,Running H2O small on AIStor...)
	@clear || true
	@env $(BENCH_ENV) $(PYTHON) tests/performance/h2o/runner.py --variant aistor --size small --workload both

.PHONY: tpch-sf10-aistor tpcds-sf10-aistor clickbench-aistor-canon-split clickbench-aistor-canon-single clickbench-aistor-rugo-split h2o-aistor job-aistor
.PHONY: tpch-sf01-aistor tpcds-sf01-aistor clickbench-aistor-canon-split-10 clickbench-aistor-rugo-split-10 h2o-small-aistor

signals: ## Run signals benchmark suite (synthetic security-findings dataset, no DuckDB baseline)
	@clear || true
	@env $(BENCH_ENV) $(PYTHON) tests/performance/signals/runner.py

medicare1-fetch: ## Download and convert Medicare1 benchmark data
	@$(PYTHON) tests/performance/medicare1/fetch_data.py

medicare1: ## Run Medicare1 benchmark vs DuckDB
	@clear || true
	@$(PYTHON) tests/performance/medicare1/run.py

medicare1-duckdb: ## Re-run DuckDB Medicare1 calibration (regenerates duckdb/results.json)
	@$(PYTHON) tests/performance/medicare1/duckdb/runner.py



coverage: ## Generate test coverage report
	$(call print_blue,"Running coverage analysis...")
	@$(PIP) install --upgrade coverage pytest
	@clear
	@MANUAL_TEST=1 $(COVERAGE) run -m pytest --color=yes
	@$(COVERAGE) report --include=$(SRC_DIR)/** --fail-under=80 -m
	@$(COVERAGE) html --include=$(SRC_DIR)/**
	$(call print_green,"Coverage report generated in htmlcov/")

# Runs exactly what CI runs, so a local pass means the same thing as a CI pass.
# The fuzzers seed themselves randomly and print the seed of every case; set
# TEST_SEED to replay a run, and TEST_ITERATIONS to go deeper than the default.
fuzz: check-python dev-install ## Run the fuzzing suite (TEST_ITERATIONS=N for a longer run)
	$(call print_blue,"Running fuzzing suite...")
	@clear || true
	@TEST_ITERATIONS=$${TEST_ITERATIONS:-1000} $(PYTHON) -m pytest tests/fuzzing/ --color=yes
	$(call print_green,"Fuzzing complete!")

# The file parsers are fuzzed separately from the SQL surface: different inputs
# (bytes we did not write), different oracle (ASan/UBSan rather than a result
# comparison), and a different toolchain (clang, no Python). See
# tests/fuzzing/native/README.md.
fuzz-native: ## Replay the native parser corpus under ASan/UBSan
	$(call print_blue,"Replaying native parser corpus...")
	@$(MAKE) -C tests/fuzzing/native replay
	$(call print_green,"Native corpus clean!")

fuzz-native-run: ## Search for new parser crashes (FUZZ_SECONDS=N per target)
	$(call print_blue,"Fuzzing native parsers...")
	@$(MAKE) -C tests/fuzzing/native run

# === TYPE CHECKING ===

mypy: ## Run type checking
	$(call print_blue,"Running type checking...")
	@$(PIP) install --upgrade mypy
	@clear
	@$(MYPY) --ignore-missing-imports --python-version 3.13 --no-strict-optional --check-untyped-defs $(SRC_DIR)

# === COMPILATION ===

# Build system: setuptools (Cython) + setuptools-rust (Rust compute crate).
# `make compile` is the only supported local path — never use `pip install`.
# Wheels for PyPI are built in CI via the same setup.py path.

compile: check-python clean ## Compile all extensions in-place
	$(call print_blue,Building Opteryx extensions...)
	@$(PYTHON) -m pip install --quiet --upgrade setuptools wheel setuptools-rust cython
	@$(PYTHON) setup.py build_ext --inplace -j $(JOBS)
	@$(PYTHON) dev/check_macho_alignment.py opteryx draken rugo skene
	$(call print_green,Compilation complete.)

compile-quick: check-python ## Incremental compilation (alias: c)
	$(call print_blue,Incremental build...)
	@$(PYTHON) setup.py build_ext --inplace -j $(JOBS)
	@$(PYTHON) dev/check_macho_alignment.py opteryx draken rugo skene
	$(call print_green,Incremental build complete.)

draken: check-python ## Build draken extensions only — isolated from opteryx Cython breakage
	$(call print_blue,Building Draken extensions \(DRAKEN_BUILD=1\)...)
	@$(PYTHON) -m pip install --quiet --upgrade setuptools wheel cython
	@DRAKEN_BUILD=1 $(PYTHON) setup.py build_ext --inplace -j $(JOBS)
	$(call print_green,Draken build complete.)

# Alias for backward compatibility
c: compile-quick

check-symbols: ## Verify no undefined symbols in compiled extensions (run after compile)
	$(call print_blue,"Checking for undefined symbols...")
	@$(PYTHON) dev/check_undefined_symbols.py || (echo "❌ Undefined symbols found — setup.py missing vendored library sources" && exit 1)
	$(call print_green,"✓ All symbols resolved")

# === CLEANUP ===

# scratch/ is never touched: it holds experiment state (A/B baseline .so snapshots
# among it) that a clean must not destroy. -prune is ignored under -delete (which
# implies -depth), so the sweeps remove with -exec instead.
clean: ## Clean build artifacts (scratch/ untouched)
	$(call print_blue,"Cleaning build artifacts...")
	@find . \( -path ./scratch -o -path ./.native-coverage \) -prune -o -name '*.so' -type f -exec rm -f {} +
	@$(PYTHON) dev/clean_cython_generated.py
	@find . -path ./scratch -prune -o -name '*.pyc' -type f -exec rm -f {} +
	@find . -path ./scratch -prune -o -name '__pycache__' -type d -exec rm -rf {} + 2>/dev/null || true
	@find . -path ./scratch -prune -o -name '*.egg-info' -type d -exec rm -rf {} + 2>/dev/null || true
	@rm -rf $(BUILD_DIR) $(DIST_DIR) target/ .coverage htmlcov/ .pytest_cache/ .mypy_cache/
	$(call print_green,"Cleanup complete!")

distclean: clean ## Deep clean including generated source files
	$(call print_blue,"Deep cleaning (removing generated files)...")
	@find . -name '*.c' -path '*/opteryx/compiled/*' -delete
	@find . -name '*.cpp' -path '*/opteryx/compiled/*' -delete
	$(call print_green,"Deep clean complete!")

# === CONVENIENCE TARGETS ===

all: compile test ## Full build and test workflow

check-all: lint mypy test coverage ## Run all checks without compilation

waterfall: ## Run IO waterfall profiler (usage: make waterfall ARGS="trace scratch/io_trace.jsonl")
	@PYTHONPATH=dev $(PYTHON) -m io_waterfall $(ARGS)

loc: ## Count LOC for production code only (excludes tests)
	$(call print_blue,'Counting LOC for production files (excluding tests)')
	@$(PYTHON) dev/count_loc_basic.py --exclude build,temp,third_party,dev,scratch,tests --ext py,pyx,c,cpp,cc,cxx,h,hpp --per-file

edge-executor: check-python compile ## Test edge-based executor with real physical plan
	$(call print_blue,"Testing EdgeBasedExecutor with real Opteryx plan...")
	@$(PYTHON) scratch/test_edge_executor_real.py

# === SQL LOGIC TESTS ===

SLT_DRIVER   := tests/tools/sqllogictest/opteryx_driver.py
SLT_ROOT     := tests/tools/sqllogictest/tests
# Use the binary on PATH if available, otherwise fall back to the sibling checkout.
SQLLOGICTEST ?= $(shell command -v sqllogictest 2>/dev/null || echo ../sqllogictest/target/release/sqllogictest)
# The command sqllogictest runs once per .slt file to execute queries. slt-coverage
# overrides it to run the driver under coverage.
SLT_CMD      ?= $(PYTHON) $(SLT_DRIVER)

.PHONY: slt slt-coverage slt-shapes slt-results slt-run-only slt-regressions slt-install

slt-install: ## Install sqllogictest binary from mabel-dev fork
	cargo install sqllogictest-bin \
	  --git https://github.com/mabel-dev/sqllogictest \
	  --locked

slt-shapes: ## Run shape-checking slt tests
	$(SQLLOGICTEST) \
	  --engine external \
	  --external-engine-command-template "$(SLT_CMD)" \
	  '$(SLT_ROOT)/shapes/*.slt'

slt-results: ## Run result-checking slt tests
	$(SQLLOGICTEST) \
	  --engine external \
	  --external-engine-command-template "$(SLT_CMD)" \
	  '$(SLT_ROOT)/results/*.slt'

slt-run-only: ## Run execute-only slt tests (no result checks)
	$(SQLLOGICTEST) \
	  --engine external \
	  --external-engine-command-template "$(SLT_CMD)" \
	  '$(SLT_ROOT)/run_only/*.slt'

slt-regressions: ## Run result-checking slt regression tests (one file per fixed bug)
	$(SQLLOGICTEST) \
	  --engine external \
	  --external-engine-command-template "$(SLT_CMD)" \
	  '$(SLT_ROOT)/regressions/*.slt'

slt: ## Run the full sqllogictest suite (every group runs; fails if any group failed)
	@status=0; \
	$(MAKE) --no-print-directory slt-shapes || status=1; \
	$(MAKE) --no-print-directory slt-results || status=1; \
	$(MAKE) --no-print-directory slt-run-only || status=1; \
	$(MAKE) --no-print-directory slt-regressions || status=1; \
	exit $$status

# Python coverage of the full suite. The driver is a subprocess per .slt file, so each
# runs under `coverage run --parallel-mode` and the data files are combined after.
# Measures PYTHON only: planning (parser, binder, optimizer) and the Python glue.
# Cython modules (.pyx) are not traced in a normal build and native code (C++/Rust) is
# not instrumented, so execution is invisible here. Report: htmlcov/slt/index.html.
# Exits non-zero if the suite failed, but still reports what the run covered.
slt-coverage: ## Run the full sqllogictest suite under Python coverage (planning code only)
	@rm -f .coverage.slt .coverage.slt.*
	@status=0; \
	COVERAGE_FILE=.coverage.slt $(MAKE) --no-print-directory slt \
	  SLT_CMD="$(PYTHON) -m coverage run --parallel-mode $(SLT_DRIVER)" || status=1; \
	COVERAGE_FILE=.coverage.slt $(COVERAGE) combine --quiet || status=1; \
	COVERAGE_FILE=.coverage.slt $(COVERAGE) report --fail-under=0 --skip-covered --sort=cover || status=1; \
	COVERAGE_FILE=.coverage.slt $(COVERAGE) html --fail-under=0 --directory=htmlcov/slt --quiet || status=1; \
	exit $$status

# Native (C/C++) line + branch coverage, clang source-based, of every suite in
# NATIVE_COV_SUITES: the Python suites drive the instrumented extensions, and the standalone
# C++ binaries (nt, skene's native suite under st) are built
# instrumented into $(NATIVE_COV_DIR)/bin and counted alongside them. Test and bench
# sources themselves are left out of the report: they are not the code under test.
# Each suite writes its own profiles, so every file is also reported per suite.
# Builds the tree instrumented in place, runs the suites, reports, then ALWAYS rebuilds
# normally so no instrumented (~1.5-3x slower) .so outlives the target. Reports
# hand-written sources only: Cython-generated C does not map back to .pyx lines, and
# third_party/ is not ours. Rust (setuptools-rust) is not instrumented. A process
# killed before exit writes no profile. Exits non-zero if the build or a suite failed.
# The instrumented extensions are checksummed after the build and checked before the report:
# another build in this tree mid-run swaps in uninstrumented ones, and the run then fails
# without a report rather than reporting their code as missing.
# The instrumented extensions are kept in $(NATIVE_COV_DIR)/objects/ (the report reads them
# there), so llvm-cov can be re-run against the profile after the normal rebuild.
# report.txt and the Parquet rows merge llvm-cov run per object (dev/native_coverage_rows.py);
# the HTML is llvm-cov over all objects at once, which can show 0 for a header function when an
# extension that never calls it is loaded first.
# Output lives in .native-coverage/ because `make compile` wipes build/ and htmlcov/.
NATIVE_COV_DIR := .native-coverage
NATIVE_COV_SUITES := q slt dt rt st nt ct
# Extensions that must come out of the instrumented compile instrumented; a build racing it
# can swap them before the checksum is taken.
NATIVE_COV_REQUIRED := draken/draken_native rugo/rugo_native skene/skene_native tyran/tyran_native \
	opteryx/operators/_operators opteryx/connectors/parquet_io/pool_reader
ifeq ($(shell uname),Darwin)
LLVM_PROFDATA ?= xcrun llvm-profdata
LLVM_COV ?= xcrun llvm-cov
else
LLVM_PROFDATA ?= llvm-profdata
LLVM_COV ?= llvm-cov
endif

.PHONY: native-coverage
native-coverage: check-python ## Native C/C++ coverage of NATIVE_COV_SUITES (instrumented build, then normal rebuild)
	@rm -rf $(NATIVE_COV_DIR) && mkdir -p $(NATIVE_COV_DIR)/profraw $(NATIVE_COV_DIR)/profdata $(NATIVE_COV_DIR)/bin
	@status=0; built=1; failed=''; \
	fail() { status=1; failed="$$failed $$1"; echo "native-coverage: $$1 FAILED" >&2; }; \
	OPTERYX_ENABLE_COVERAGE=1 $(MAKE) --no-print-directory compile || { fail instrumented-compile; built=0; }; \
	if [ $$built = 1 ]; then \
	  find draken rugo skene tyran opteryx -name '*.so' -type f | xargs grep -l --binary-files=text __llvm_covmap | sort \
	    | xargs cksum > $(NATIVE_COV_DIR)/instrumented.cksum; \
	  [ -s $(NATIVE_COV_DIR)/instrumented.cksum ] || { fail no-instrumented-extensions; built=0; }; \
	  for ext in $(NATIVE_COV_REQUIRED); do \
	    grep -q " $$ext\.cpython-[^ ]*\.so$$" $(NATIVE_COV_DIR)/instrumented.cksum \
	      || { echo "native-coverage: $$ext is not instrumented (rebuilt by another build mid-compile?)" >&2; fail uninstrumented-$$ext; built=0; }; \
	  done; \
	fi; \
	if [ $$built = 1 ]; then \
	  for suite in $(NATIVE_COV_SUITES); do \
	    mkdir -p $(NATIVE_COV_DIR)/profraw/$$suite; \
	    LLVM_PROFILE_FILE="$(CURDIR)/$(NATIVE_COV_DIR)/profraw/$$suite/%p-%m.profraw" \
	      $(MAKE) --no-print-directory $$suite NATIVE_TEST_DIR=$(CURDIR)/$(NATIVE_COV_DIR)/bin \
	      NATIVE_COV_FLAGS='-fprofile-instr-generate -fcoverage-mapping -fprofile-update=atomic' || fail $$suite; \
	  done; \
	  suites_passed=$$((1 - status)); \
	  awk '{print $$3}' $(NATIVE_COV_DIR)/instrumented.cksum | xargs cksum > $(NATIVE_COV_DIR)/instrumented.after; \
	  if ! cmp -s $(NATIVE_COV_DIR)/instrumented.cksum $(NATIVE_COV_DIR)/instrumented.after; then \
	    echo "native-coverage: extensions changed during the run (another build in this tree?) - no report:" >&2; \
	    diff $(NATIVE_COV_DIR)/instrumented.cksum $(NATIVE_COV_DIR)/instrumented.after | grep '^>' | awk '{print "  " $$4}' >&2; \
	    fail extensions-rebuilt-during-run; \
	  else \
	  for suite in $(NATIVE_COV_SUITES); do \
	    find $(NATIVE_COV_DIR)/profraw/$$suite -name '*.profraw' > $(NATIVE_COV_DIR)/profraw/$$suite.list; \
	    if [ -s $(NATIVE_COV_DIR)/profraw/$$suite.list ]; then \
	      $(LLVM_PROFDATA) merge -sparse -f $(NATIVE_COV_DIR)/profraw/$$suite.list \
	        -o $(NATIVE_COV_DIR)/profdata/$$suite.profdata || fail profdata-merge-$$suite; \
	    else fail no-profiles-$$suite; fi; \
	  done; \
	  $(LLVM_PROFDATA) merge -sparse $(NATIVE_COV_DIR)/profdata/*.profdata -o $(NATIVE_COV_DIR)/merged.profdata || fail profdata-merge; \
	  awk '{print $$3}' $(NATIVE_COV_DIR)/instrumented.cksum | tar -cf - -T - | { mkdir -p $(NATIVE_COV_DIR)/objects && tar -xf - -C $(NATIVE_COV_DIR)/objects; } \
	    || fail keep-instrumented-objects; \
	  { awk '{print "$(NATIVE_COV_DIR)/objects/" $$3}' $(NATIVE_COV_DIR)/instrumented.cksum; \
	    find $(NATIVE_COV_DIR)/bin -type f -perm -u+x | xargs grep -l --binary-files=text __llvm_covmap; } \
	    > $(NATIVE_COV_DIR)/objects.list; \
	  objs=$$(sed '2,$$ s/^/-object=/' $(NATIVE_COV_DIR)/objects.list); \
	  find draken rugo skene tyran src opteryx -type f \( -name '*.c' -o -name '*.cc' -o -name '*.cpp' -o -name '*.h' -o -name '*.hpp' \) \
	    -not -path '*/third_party/*' -not -path '*/build/*' \
	    -not -name '*_test.cpp' -not -name 'test_*.cpp' -not -name '*_bench.cpp' -not -name 'bench_*.cpp' \
	    -not -path 'skene/tests/*' -not -path 'skene/bench/*' -not -path 'draken/tests/*' \
	    | xargs grep -L 'Generated by Cython' > $(NATIVE_COV_DIR)/sources.list; \
	  $(LLVM_COV) show -format=html -output-dir=$(NATIVE_COV_DIR)/html -instr-profile=$(NATIVE_COV_DIR)/merged.profdata \
	    $$objs $$(cat $(NATIVE_COV_DIR)/sources.list) || fail llvm-cov-html; \
	  echo "== Native coverage by component =="; \
	  LLVM_PROFILE_FILE=/dev/null $(PYTHON) dev/native_coverage_rows.py --llvm-cov "$(LLVM_COV)" \
	    --profdata $(NATIVE_COV_DIR)/merged.profdata --suite-profdata $(NATIVE_COV_DIR)/profdata \
	    --objects $(NATIVE_COV_DIR)/objects.list --sources $(NATIVE_COV_DIR)/sources.list \
	    --suites $$(echo $(NATIVE_COV_SUITES) | tr ' ' ,) --suites-passed $$suites_passed \
	    --out $(NATIVE_COV_DIR)/coverage_components.parquet \
	    --files-out $(NATIVE_COV_DIR)/coverage_files.parquet --report $(NATIVE_COV_DIR)/report.txt || fail coverage-rows; \
	  echo "Per-file: $(NATIVE_COV_DIR)/report.txt   HTML: $(NATIVE_COV_DIR)/html/index.html"; \
	  fi; \
	fi; \
	echo "Rebuilding without instrumentation..."; \
	$(MAKE) --no-print-directory compile || fail rebuild; \
	if [ $$status != 0 ]; then echo "native-coverage FAILED steps:$$failed" >&2; fi; \
	exit $$status
