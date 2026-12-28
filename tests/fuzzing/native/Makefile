# Native fuzzing — the file parsers, which are the only code here that reads
# bytes it did not write.
#
#   make replay     build the replay drivers and run the corpus (works everywhere)
#   make fuzz       build the libFuzzer targets
#   make run        build and fuzz for FUZZ_SECONDS each (default 60), or for
#                   FUZZ_RUNS inputs each when that is set
#   make clean
#
# Plain make, matching skene/Makefile: cmake is not reliably present on the dev
# machine and `make` is the sanctioned interface in opteryx-core.
#
# WHY TWO BUILDS. libFuzzer's runtime (libclang_rt.fuzzer_osx.a) does not ship
# with Apple's Command Line Tools, so `-fsanitize=fuzzer` does not link on a
# stock macOS dev machine — the platform this repo is developed on. `replay`
# needs only ASan/UBSan, so a developer can run and debug the same harnesses
# locally; `fuzz` searches for new inputs where the runtime exists (CI, Linux).
# The harness sources are identical either way: replay_main.cpp supplies the
# main() that libFuzzer would otherwise provide.
#
# SANITIZERS ARE THE ORACLE. Every parser under test reports malformed input by
# returning a status or throwing, and both are a PASS — refusing a bad file is
# the reader working. Only a crash, a hang, or an ASan/UBSan report is a
# failure. That is why the sources under test are COMPILED here with the
# sanitizer flags rather than linked from a prebuilt library: linking
# skene/build/libskene.a would leave the very code being fuzzed uninstrumented.

ROOT     ?= $(CURDIR)/../../..
# `?=` cannot override make's built-in CXX=g++ / CC=cc; only replace those built-ins, never a user's choice.
ifeq ($(origin CXX),default)
CXX      := clang++
endif
ifeq ($(origin CC),default)
CC       := clang
endif
CXXSTD   ?= -std=c++20
OPT      ?= -O1
SAN      ?= -fsanitize=address,undefined -fno-omit-frame-pointer
# -w because the code under test is not this harness's to warn about; the
# harness sources themselves are small enough to keep clean by inspection.
BASE     := $(CXXSTD) $(OPT) -g $(SAN) -w
# UBSan's check on a signed __int128 multiply calls __muloti4, which only compiler-rt provides (libgcc does not).
ifneq ($(shell uname),Darwin)
BASE     += --rtlib=compiler-rt
endif
BUILD    := build
CORPUS   := corpus
FUZZ_SECONDS ?= 60
FUZZ_RUNS    ?=
FUZZ_LIMIT   := $(if $(FUZZ_RUNS),-runs=$(FUZZ_RUNS),-max_total_time=$(FUZZ_SECONDS))

# --- shared include roots -----------------------------------------------------
DRAKEN_INC := -I$(ROOT)/draken -I$(ROOT)/draken/core -I$(ROOT)/draken/simd \
              -I$(ROOT)/third_party/cyan4973 -I$(ROOT)/third_party/mabel/carchar \
              -I$(ROOT)/third_party/ankerl

# --- skene --------------------------------------------------------------------
# zstd is compiled in because per-section compression is part of the format, so
# a decompressor fed a hostile section is in scope.
#
# huf_decompress.cpp references BMI2 fast-path symbols
# (HUF_decompress4X1/4X2_usingDTable_internal_fast_asm_loop) that are defined
# in huf_decompress_amd64.S, not in any .cpp — the *.cpp wildcard alone links
# on arm64 (the asm is dead code there) but leaves those symbols undefined on
# x86-64. skene/Makefile hits the same trap; see its ZSTD_OBJS comment.
ZSTD_DIR  := $(ROOT)/third_party/zstd
ZSTD_SRCS := $(wildcard $(ZSTD_DIR)/common/*.cpp) \
             $(wildcard $(ZSTD_DIR)/compress/*.cpp) \
             $(wildcard $(ZSTD_DIR)/decompress/*.cpp) \
             $(ZSTD_DIR)/decompress/huf_decompress_amd64.S

# skene's LZ4 codec (skene/src/encoding.cpp) needs the vendored implementation;
# without -I/lz4.c this only fails at link time, since Ubuntu CI runners have
# liblz4-dev's header on the system include path already.
LZ4_DIR   := $(ROOT)/third_party/lz4

SKENE_INC  := -I$(ROOT)/skene/include -I$(ROOT)/skene/src -I$(ZSTD_DIR) \
              -I$(LZ4_DIR) $(DRAKEN_INC)
# The file sketch hashes with draken's Vector.hash() family
# (src/sketch.cpp -> draken/ops/hash.h -> simd_hash_i64), and simd_hash.cpp
# needs simd_env/cpu_features — the same three TUs skene/Makefile links.
SKENE_SRCS := $(wildcard $(ROOT)/skene/src/*.cpp) \
              $(ROOT)/draken/core/vector_alloc.cpp \
              $(ROOT)/draken/core/mem_account.cpp \
              $(ROOT)/draken/core/slab_pool.cpp \
              $(ROOT)/draken/simd/simd_hash.cpp \
              $(ROOT)/draken/simd/simd_env.cpp \
              $(ROOT)/draken/simd/cpu_features.cpp \
              $(LZ4_DIR)/lz4.c \
              $(ZSTD_SRCS)
# skene_native.cpp is the Cython shim and needs Python; the format code does not.
SKENE_SRCS := $(filter-out %/skene_native.cpp,$(SKENE_SRCS))
# Let the mutator past the integrity layer. Every mutation of a real .skene file
# breaks a checksum, so without this the read is rejected before reaching the
# structural validation and buffer building that carry the memory-safety risk —
# measured, 300 random mutations all bounced. Skips only the COMPARISON: bounds
# checks still run ahead of every checksum, so this never converts a rejected
# read into an out-of-bounds one. See skene/include/skene/checksum.h, and
# `make -C skene check-no-fuzz-flag`, which asserts no shipping build sets it.
SKENE_DEFS := -DSKENE_FUZZING_SKIP_CHECKSUM

# --- rugo parquet -------------------------------------------------------------
PARQUET_INC  := -I$(ROOT)/rugo/src -I$(ROOT)/rugo/src/parquet $(DRAKEN_INC) \
                -I$(ZSTD_DIR) -I$(ROOT)/third_party/bshoshany \
                -I$(ROOT)/third_party/snappy -I$(ROOT)/third_party/lz4 \
                -I$(ROOT)/third_party/miniz -I$(ROOT)/third_party/libdeflate \
                -I$(ROOT)/third_party/mabel -I$(ROOT)/third_party/jkjeon/include \
                -I$(ROOT)/third_party/yyjson/src
# %_test.cpp carries its own main() and would collide with replay_main.cpp's.
# _parquet_column_wrap.cpp is the Python edge (Python.h), excluded like the
# JSONL/CSV column builders below.
PARQUET_SRCS := $(filter-out %_test.cpp %/_parquet_column_wrap.cpp,$(wildcard $(ROOT)/rugo/src/parquet/*.cpp)) \
                $(ROOT)/third_party/snappy/snappy.cc \
                $(ROOT)/third_party/snappy/snappy-sinksource.cc \
                $(ROOT)/third_party/snappy/snappy-stubs-internal.cc \
                $(ROOT)/third_party/lz4/lz4.c \
                $(ROOT)/third_party/miniz/miniz_tinfl.cpp \
                $(ROOT)/draken/core/vector_alloc.cpp \
                $(ROOT)/draken/core/mem_account.cpp \
                $(ROOT)/draken/core/slab_pool.cpp \
                $(ROOT)/draken/core/chunk_cache.cpp \
                $(ROOT)/draken/core/trace_bridge.cpp \
                $(ROOT)/third_party/mabel/zstd/mabel_zstd.cpp \
                $(ZSTD_SRCS)
# C sources: libdeflate for the GZIP codec (compression.cpp), mabel base64 for the
# STRUCT/MAP JSON-text renderer (nested_json.cpp; its float text is header-only
# dragonbox), yyjson for its JSON path reads (draken/ops/json_extract.h).
PARQUET_CSRCS := $(ROOT)/third_party/yyjson/src/yyjson.c \
                 $(ROOT)/third_party/libdeflate/lib/deflate_decompress.c \
                 $(ROOT)/third_party/libdeflate/lib/gzip_decompress.c \
                 $(ROOT)/third_party/libdeflate/lib/crc32.c \
                 $(ROOT)/third_party/libdeflate/lib/utils.c \
                 $(ROOT)/third_party/libdeflate/lib/arm/cpu_features.c \
                 $(ROOT)/third_party/libdeflate/lib/x86/cpu_features.c \
                 $(wildcard $(ROOT)/third_party/mabel/base64/*.c)
PARQUET_DEFS := -DRUGO_PARQUET_CREATED_BY='"opteryx-fuzz"' -DHAVE_ZSTD

# --- rugo jsonl / csv ---------------------------------------------------------
# The column builders are excluded from both: they return PyObject* and so
# cannot run outside an interpreter. Everything upstream of them — the scanners,
# the document map, the quote FSM — is pure C++ and is where the bounds
# arithmetic lives.
TEXT_INC   := -I$(ROOT)/rugo/src $(DRAKEN_INC) -I$(ROOT)/third_party/fastfloat \
              -I$(ROOT)/third_party/bshoshany -I$(ROOT)/src/cpp
# declared_type.cpp: explicit_schema / predicate-literal type names (interpreter.cpp).
# mem_account.cpp + slab_pool.cpp: ByteArena allocates through draken_malloc (core/alloc.h),
# whose large tier is the slab pool.
JSONL_SRCS := $(filter-out %/column_builder.cpp,$(wildcard $(ROOT)/rugo/src/jsonl/core/*.cpp)) \
              $(ROOT)/rugo/src/declared_type.cpp \
              $(ROOT)/draken/core/mem_account.cpp \
              $(ROOT)/draken/core/slab_pool.cpp
CSV_SRCS   := $(filter-out %/csv_column_builder.cpp,$(wildcard $(ROOT)/rugo/src/csv/core/*.cpp))

# --- rugo avro ----------------------------------------------------------------
# All of it is pure C++ (the Python edge is _avro_column_wrap.cpp, excluded). The
# reader resolves yyjson and mabel base64 from draken_native and ryu's d2fixed from
# the rugo_native text casts in the wheel; here they are compiled in.
AVRO_INC  := -I$(ROOT)/rugo/src -I$(ROOT)/rugo/src/avro $(DRAKEN_INC) -I$(ZSTD_DIR) \
             -I$(ROOT)/third_party/snappy -I$(ROOT)/third_party/lz4 \
             -I$(ROOT)/third_party/miniz -I$(ROOT)/third_party/yyjson/src \
             -I$(ROOT)/third_party/mabel -I$(ROOT)/third_party/ulfjack/ryu \
             -I$(ROOT)/third_party/jkjeon/include \
             -I$(ROOT)/third_party/libdeflate -I$(ROOT)/third_party/bzip2
AVRO_SRCS := $(ROOT)/rugo/src/avro/avro_schema.cpp \
             $(ROOT)/rugo/src/avro/avro_container.cpp \
             $(ROOT)/rugo/src/avro/avro_reader.cpp \
             $(ROOT)/draken/core/mem_account.cpp \
             $(ROOT)/draken/core/slab_pool.cpp \
             $(ROOT)/third_party/snappy/snappy.cc \
             $(ROOT)/third_party/snappy/snappy-sinksource.cc \
             $(ROOT)/third_party/snappy/snappy-stubs-internal.cc \
             $(ROOT)/third_party/miniz/miniz_tinfl.cpp \
             $(ZSTD_SRCS)
# C sources: compiled as C (clang++ would compile a .c as C++, which these are not).
AVRO_CSRCS := $(ROOT)/third_party/yyjson/src/yyjson.c \
              $(ROOT)/third_party/libdeflate/lib/deflate_decompress.c \
              $(ROOT)/third_party/libdeflate/lib/utils.c \
              $(ROOT)/third_party/libdeflate/lib/arm/cpu_features.c \
              $(ROOT)/third_party/libdeflate/lib/x86/cpu_features.c \
              $(ROOT)/rugo/src/avro/_bzip2_lib.c \
              $(wildcard $(ROOT)/third_party/mabel/base64/*.c) \
              $(ROOT)/third_party/ulfjack/ryu/d2fixed.c

# --- tyran --------------------------------------------------------------------
# Two harnesses. fuzz_tyran.cpp is DIFFERENTIAL: its oracle is RE2, whose answers
# tyran promises, plus the sanitizers. fuzz_tyran_blob.cpp feeds the program
# decoder arbitrary blobs, oracle the sanitizers. The full vendored RE2 is
# compiled in: tyran's compiler uses its parser, the oracle its matchers.
RE2_DIR    := $(ROOT)/third_party/re2
TYRAN_INC  := -I$(ROOT)/tyran/include -I$(RE2_DIR) -pthread
TYRAN_SRCS := $(ROOT)/tyran/src/program.cpp $(ROOT)/tyran/src/matcher.cpp $(ROOT)/tyran/src/compile.cpp \
              $(addprefix $(RE2_DIR)/re2/,$(addsuffix .cc,bitstate compile dfa nfa onepass parse \
                perl_groups prog re2 regexp simplify stringpiece tostring unicode_casefold unicode_groups)) \
              $(RE2_DIR)/util/rune.cc $(RE2_DIR)/util/strutil.cc
# UBSan reports and carries on by default; a tyran run must stop at the first.
TYRAN_SAN  := -fno-sanitize-recover=all
TYRAN_DEPS := $(TYRAN_SRCS) $(wildcard $(ROOT)/tyran/include/tyran/*.h)
TYRAN_SECONDS ?= 60
TYRAN_JOBS    ?= 4

# --- mabel zstd ---------------------------------------------------------------
# DIFFERENTIAL against libzstd. The HUF_ flags make libzstd require every Huffman
# stream to end exactly, as ours does, so no exemption is needed for that; they are
# this target's only, its libzstd being compiled into it alone. No compressor, and
# no assembly: the flags leave nothing for huf_decompress_amd64.S to do.
MZSTD_DIR  := $(ROOT)/third_party/mabel/zstd
MZSTD_INC  := -fno-sanitize-recover=all -DHUF_FORCE_DECOMPRESS_X1 -DHUF_DISABLE_FAST_DECODE -DZSTD_DISABLE_ASM=1 \
              -I$(MZSTD_DIR) -I$(ZSTD_DIR) -I$(ZSTD_DIR)/common
MZSTD_SRCS := $(MZSTD_DIR)/mabel_zstd.cpp \
              $(wildcard $(ZSTD_DIR)/common/*.cpp) \
              $(wildcard $(ZSTD_DIR)/decompress/*.cpp)

# Overridable so a release pipeline gates on its OWN parsers and nothing else:
# skene's floor should not go red because a Parquet corpus input regressed, and
# rugo's should not go red because a .skene one did.
#   make replay TARGETS=skene
#   make replay TARGETS="parquet jsonl csv"
TARGETS ?= skene parquet jsonl csv avro tyran tyran_blob zstd

# Rebuild when the code under test changes, not only when a harness does.
# Without these a developer edits skene/reader.cpp, runs `make fuzz-native`, and
# replays a stale binary that reports clean — the same class of trap as a build
# that ignores header changes. Headers are globbed alongside the sources
# because they carry as much of these parsers as the .cpp files do.
SKENE_DEPS   := $(SKENE_SRCS) $(wildcard $(ROOT)/skene/include/skene/*.h) \
                $(wildcard $(ROOT)/skene/src/*.h)
PARQUET_DEPS := $(PARQUET_SRCS) $(PARQUET_CSRCS) $(wildcard $(ROOT)/rugo/src/parquet/*.hpp) \
                $(ROOT)/third_party/mabel/zstd/mabel_zstd.hpp
JSONL_DEPS   := $(JSONL_SRCS) $(wildcard $(ROOT)/rugo/src/jsonl/core/*.hpp)
CSV_DEPS     := $(CSV_SRCS) $(wildcard $(ROOT)/rugo/src/csv/core/*.hpp)
MZSTD_DEPS   := $(MZSTD_SRCS) $(MZSTD_DIR)/mabel_zstd.hpp
AVRO_DEPS    := $(filter-out %.S,$(AVRO_SRCS)) $(AVRO_CSRCS) $(wildcard $(ROOT)/rugo/src/avro/*.hpp)

.PHONY: all replay fuzz run clean check-fuzzer corpus-dirs tyran-search

all: replay

# ---------------------------------------------------------------------------
# Replay drivers — corpus in, sanitizer report out. No libFuzzer needed.
# ---------------------------------------------------------------------------
$(BUILD):
	@mkdir -p $(BUILD)

$(BUILD)/skene_replay: fuzz_skene.cpp replay_main.cpp $(SKENE_DEPS) | $(BUILD)
	$(CXX) $(BASE) $(SKENE_DEFS) $(SKENE_INC) fuzz_skene.cpp replay_main.cpp $(SKENE_SRCS) -o $@

$(BUILD)/parquet_replay: fuzz_parquet.cpp replay_main.cpp $(PARQUET_DEPS) | $(BUILD)
	$(call COBJS,parquet,$(PARQUET_CSRCS),$(PARQUET_INC))
	$(CXX) $(BASE) $(PARQUET_DEFS) $(PARQUET_INC) fuzz_parquet.cpp replay_main.cpp $(PARQUET_SRCS) $(BUILD)/parquet_c/*.o -o $@

$(BUILD)/jsonl_replay: fuzz_jsonl.cpp replay_main.cpp $(JSONL_DEPS) | $(BUILD)
	$(CXX) $(BASE) $(TEXT_INC) fuzz_jsonl.cpp replay_main.cpp $(JSONL_SRCS) -o $@

$(BUILD)/csv_replay: fuzz_csv.cpp replay_main.cpp $(CSV_DEPS) | $(BUILD)
	$(CXX) $(BASE) $(TEXT_INC) fuzz_csv.cpp replay_main.cpp $(CSV_SRCS) -o $@

# Compiles a target's C sources as C into $(BUILD)/<target>_c/.
# $(1) = target, $(2) = C sources, $(3) = include flags. _GNU_SOURCE: libdeflate's
# arm/cpu_features.c needs O_CLOEXEC, which glibc hides under strict -std=c11.
COBJS = @rm -rf $(BUILD)/$(1)_c && mkdir -p $(BUILD)/$(1)_c && for f in $(2); do \
	  $(CC) -std=c11 -D_GNU_SOURCE $(OPT) -g $(SAN) -w $(3) -c $$f -o $(BUILD)/$(1)_c/$$(basename $$(dirname $$f))_$$(basename $$f .c).o || exit 1; done

$(BUILD)/avro_replay: fuzz_avro.cpp replay_main.cpp $(AVRO_DEPS) | $(BUILD)
	$(call COBJS,avro,$(AVRO_CSRCS),$(AVRO_INC))
	$(CXX) $(BASE) $(AVRO_INC) fuzz_avro.cpp replay_main.cpp $(AVRO_SRCS) $(BUILD)/avro_c/*.o -o $@

$(BUILD)/tyran_replay: fuzz_tyran.cpp replay_main.cpp $(TYRAN_DEPS) | $(BUILD)
	$(CXX) $(BASE) $(TYRAN_SAN) $(TYRAN_INC) fuzz_tyran.cpp replay_main.cpp $(TYRAN_SRCS) -o $@

$(BUILD)/tyran_blob_replay: fuzz_tyran_blob.cpp replay_main.cpp $(TYRAN_DEPS) | $(BUILD)
	$(CXX) $(BASE) $(TYRAN_SAN) $(TYRAN_INC) fuzz_tyran_blob.cpp replay_main.cpp $(TYRAN_SRCS) -o $@

$(BUILD)/zstd_replay: fuzz_zstd.cpp replay_main.cpp $(MZSTD_DEPS) | $(BUILD)
	$(CXX) $(BASE) $(MZSTD_INC) fuzz_zstd.cpp replay_main.cpp $(MZSTD_SRCS) -o $@

REPLAY_BINS := $(addprefix $(BUILD)/,$(addsuffix _replay,$(TARGETS)))

# Replays every corpus input, including any crash input a fuzzing run has
# committed. Empty corpus is not silently a pass: it reports the count.
replay: $(REPLAY_BINS)
	@fail=0; \
	for t in $(TARGETS); do \
	  inputs=$$(ls $(CORPUS)/$$t/* 2>/dev/null); \
	  count=$$(printf '%s\n' "$$inputs" | grep -c . || true); \
	  echo "== $$t ($$count input(s))"; \
	  if [ "$$count" -gt 0 ]; then \
	    $(BUILD)/$${t}_replay $$inputs >/dev/null || fail=1; \
	  fi; \
	done; \
	if [ $$fail -ne 0 ]; then echo "REPLAY FAILED"; exit 1; fi; \
	echo "corpus replayed clean"

# ---------------------------------------------------------------------------
# libFuzzer targets — search for new inputs.
# ---------------------------------------------------------------------------
# Fail with the actual remedy rather than a linker error about a missing .a.
check-fuzzer: | $(BUILD)
	@echo 'extern "C" int LLVMFuzzerTestOneInput(const unsigned char*, unsigned long){return 0;}' > $(BUILD)/.probe.cpp
	@$(CXX) $(CXXSTD) -fsanitize=fuzzer $(BUILD)/.probe.cpp -o $(BUILD)/.probe 2>/dev/null || { \
	  echo "ERROR: this toolchain has no libFuzzer runtime."; \
	  echo "       Apple's Command Line Tools ship libFuzzer's headers but not"; \
	  echo "       libclang_rt.fuzzer_osx.a, so -fsanitize=fuzzer cannot link."; \
	  echo "       Use 'make replay' locally; 'make fuzz' runs in CI on Linux."; \
	  exit 1; }
	@rm -f $(BUILD)/.probe $(BUILD)/.probe.cpp

$(BUILD)/skene_fuzz: fuzz_skene.cpp $(SKENE_DEPS) | $(BUILD)
	$(CXX) $(BASE) -fsanitize=fuzzer $(SKENE_DEFS) $(SKENE_INC) $< $(SKENE_SRCS) -o $@

$(BUILD)/parquet_fuzz: fuzz_parquet.cpp $(PARQUET_DEPS) | $(BUILD)
	$(call COBJS,parquet,$(PARQUET_CSRCS),$(PARQUET_INC))
	$(CXX) $(BASE) -fsanitize=fuzzer $(PARQUET_DEFS) $(PARQUET_INC) $< $(PARQUET_SRCS) $(BUILD)/parquet_c/*.o -o $@

$(BUILD)/jsonl_fuzz: fuzz_jsonl.cpp $(JSONL_DEPS) | $(BUILD)
	$(CXX) $(BASE) -fsanitize=fuzzer $(TEXT_INC) $< $(JSONL_SRCS) -o $@

$(BUILD)/csv_fuzz: fuzz_csv.cpp $(CSV_DEPS) | $(BUILD)
	$(CXX) $(BASE) -fsanitize=fuzzer $(TEXT_INC) $< $(CSV_SRCS) -o $@

$(BUILD)/avro_fuzz: fuzz_avro.cpp $(AVRO_DEPS) | $(BUILD)
	$(call COBJS,avro,$(AVRO_CSRCS),$(AVRO_INC))
	$(CXX) $(BASE) -fsanitize=fuzzer $(AVRO_INC) $< $(AVRO_SRCS) $(BUILD)/avro_c/*.o -o $@

$(BUILD)/tyran_fuzz: fuzz_tyran.cpp $(TYRAN_DEPS) | $(BUILD)
	$(CXX) $(BASE) -fsanitize=fuzzer $(TYRAN_SAN) $(TYRAN_INC) $< $(TYRAN_SRCS) -o $@

$(BUILD)/tyran_blob_fuzz: fuzz_tyran_blob.cpp $(TYRAN_DEPS) | $(BUILD)
	$(CXX) $(BASE) -fsanitize=fuzzer $(TYRAN_SAN) $(TYRAN_INC) $< $(TYRAN_SRCS) -o $@

$(BUILD)/zstd_fuzz: fuzz_zstd.cpp $(MZSTD_DEPS) | $(BUILD)
	$(CXX) $(BASE) -fsanitize=fuzzer $(MZSTD_INC) $< $(MZSTD_SRCS) -o $@

FUZZ_BINS := $(addprefix $(BUILD)/,$(addsuffix _fuzz,$(TARGETS)))

fuzz: check-fuzzer $(FUZZ_BINS)
	@echo "built: $(FUZZ_BINS)"

# A crashing input is written into the corpus, so committing it turns the
# discovery into a permanent regression case for `make replay`.
run: fuzz corpus-dirs
	@fail=0; \
	for t in $(TARGETS); do \
	  echo "== fuzzing $$t ($(FUZZ_LIMIT))"; \
	  $(BUILD)/$${t}_fuzz $(CORPUS)/$$t \
	    $(FUZZ_LIMIT) -print_final_stats=1 \
	    -artifact_prefix=$(CORPUS)/$$t/ || fail=1; \
	done; \
	if [ $$fail -ne 0 ]; then echo "FUZZING FOUND A CRASH — see corpus/ for the input"; exit 1; fi

# ---------------------------------------------------------------------------
# tyran's grammar-driven search: runs on the Mac, no libFuzzer needed.
# ---------------------------------------------------------------------------
# Byte mutation rarely makes a regex that parses, so tyran_gen_main.cpp writes
# patterns from a grammar instead and runs them through the same harnesses.
# TYRAN_JOBS of each harness for TYRAN_SECONDS; a failing input lands in
# corpus/<target>/crash-<seed>-<n>, where `make replay` picks it up.
$(BUILD)/tyran_gen: tyran_gen_main.cpp fuzz_tyran.cpp $(TYRAN_DEPS) | $(BUILD)
	$(CXX) $(BASE) $(TYRAN_SAN) $(TYRAN_INC) tyran_gen_main.cpp fuzz_tyran.cpp $(TYRAN_SRCS) -o $@

$(BUILD)/tyran_blob_gen: tyran_gen_main.cpp fuzz_tyran_blob.cpp $(TYRAN_DEPS) | $(BUILD)
	$(CXX) $(BASE) $(TYRAN_SAN) -DTYRAN_GEN_BLOB $(TYRAN_INC) tyran_gen_main.cpp fuzz_tyran_blob.cpp $(TYRAN_SRCS) -o $@

tyran-search: $(BUILD)/tyran_gen $(BUILD)/tyran_blob_gen
	@mkdir -p $(CORPUS)/tyran $(CORPUS)/tyran_blob
	@fail=0; pids=""; base=$$(date +%s); \
	for j in $$(seq 1 $(TYRAN_JOBS)); do \
	  $(BUILD)/tyran_gen $$((base + j)) $(TYRAN_SECONDS) $(CORPUS)/tyran & pids="$$pids $$!"; \
	  $(BUILD)/tyran_blob_gen $$((base + j)) $(TYRAN_SECONDS) $(CORPUS)/tyran_blob & pids="$$pids $$!"; \
	done; \
	for p in $$pids; do wait $$p || fail=1; done; \
	if [ $$fail -ne 0 ]; then echo "TYRAN SEARCH FOUND A FAILURE: see corpus/tyran*/crash-*"; exit 1; fi

corpus-dirs:
	@for t in $(TARGETS); do mkdir -p $(CORPUS)/$$t; done

clean:
	rm -rf $(BUILD)
