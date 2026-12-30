# tyran vs RE2, native, identical bytes. See tyran_vs_re2.cpp.
#
#   python dev/tyran_bench/dump_subjects.py     once: writes scratch/tyran_bench/*.bin
#   make -C dev/tyran_bench run [ARGS="--filter m_ --rounds 9 --batch 65536 --csv out.csv"]
#
# Flags match the extension build (build_common.py CPP_FLAGS): -O3, plus the same
# ISA floor per architecture, so the timings are of the code the wheel ships.
# The full vendored RE2 is compiled in: tyran's compiler uses its parser, the
# other arm its matchers.

ROOT   ?= $(abspath $(CURDIR)/../..)
CXX    ?= clang++
UNAME_M := $(shell uname -m)
UNAME_S := $(shell uname -s)
ARCH   :=
ifeq ($(UNAME_M),x86_64)
ARCH   := -march=haswell -mtune=generic
endif
ifeq ($(UNAME_S)-$(UNAME_M),Linux-aarch64)
ARCH   := -march=armv8-a+crc+aes -mtune=generic
endif
FLAGS  := -std=c++20 -O3 -DNDEBUG -w $(ARCH) -pthread
RE2    := $(ROOT)/third_party/re2
INC    := -I$(ROOT)/tyran/include -I$(RE2)
SRCS   := $(ROOT)/tyran/src/program.cpp $(ROOT)/tyran/src/matcher.cpp $(ROOT)/tyran/src/compile.cpp \
          $(addprefix $(RE2)/re2/,$(addsuffix .cc,bitstate compile dfa nfa onepass parse perl_groups \
            prog re2 regexp simplify stringpiece tostring unicode_casefold unicode_groups)) \
          $(RE2)/util/rune.cc $(RE2)/util/strutil.cc
DEPS   := $(SRCS) $(wildcard $(ROOT)/tyran/include/tyran/*.h)
BIN    := build/tyran_vs_re2

.PHONY: all run clean
all: $(BIN)

$(BIN): tyran_vs_re2.cpp $(DEPS)
	@mkdir -p build
	$(CXX) $(FLAGS) $(INC) tyran_vs_re2.cpp $(SRCS) -o $@

# From the repo root, where the workload and subject paths are relative to.
run: $(BIN)
	cd $(ROOT) && $(CURDIR)/$(BIN) $(ARGS)

clean:
	rm -rf build
