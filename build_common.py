"""
Shared build machinery for the two wheels built from this single source tree:

  * ``opteryx_core`` — the full SQL engine (root ``setup.py``), which bundles
    draken + rugo intrinsically.
  * ``rugo`` — the standalone, dependency-free file engine (``rugo/setup.py``),
    which ships draken + rugo only.

Both wheels compile the SAME draken/rugo sources; only the *packaging* differs.
This module is the single source of truth for everything they share — the
``build_ext`` subclass, compiler/linker flags, include dirs, the draken vendor
helpers, and the draken + rugo extension definitions themselves
(``draken_rugo_extensions``) — so the two builds can never drift apart.

IMPORTANT: this module must stay import-safe. No subprocess calls, no file
generation, no ``setup()`` — only pure definitions driven by env/platform.
The side-effectful, opteryx-only pieces (libcurl resolution, consolidated
nanobind module generation, onnxruntime) live in the root ``setup.py``.
``write_draken_abi_modules`` is *defined* here so both wheels stamp
identically, but it writes nothing until a ``setup.py`` calls it.
"""

import hashlib
import os
import platform
import sysconfig as _sysconfig
import threading

from setuptools import Extension
from setuptools.command.build_ext import build_ext as build_ext_orig


# Thread-local storage so each parallel ThreadPool worker in build_extensions
# sees its own per-extension build_temp without clobbering other threads.
_build_temp_local = threading.local()


# Platform detection
def is_mac():
    return platform.system() == "Darwin"


def is_win():
    return platform.system() == "Windows"


def is_linux():
    return platform.system() == "Linux"


# Architecture detection for SIMD
def detect_architecture():
    machine = platform.machine().lower()
    # Respect environment ARCHFLAGS when cross-compiling or building universal
    # wheels (e.g., ``-arch x86_64 -arch arm64``). This makes the build
    # deterministic wrt which arch-specific sources to include.
    archflags = os.environ.get("ARCHFLAGS", "").lower()
    has_x86 = "x86_64" in archflags
    has_arm = "arm64" in archflags or "aarch64" in archflags
    if has_x86 and not has_arm:
        return "x86_64"
    if has_arm and not has_x86:
        return "aarch64"
    if has_x86 and has_arm:
        # Universal build - don't infer a single architecture. Leave
        # autodetection using the host platform below, which avoids
        # including arch-specific assembly for both targets in a single
        # compile invocation.
        pass
    # Distinguish between 32-bit ARM (arm/armv7) and 64-bit ARM (aarch64/arm64)
    if "aarch64" in machine or "arm64" in machine:
        return "aarch64"
    if "arm" in machine:
        return "arm"
    if "x86" in machine or "amd64" in machine:
        return "x86_64"
    if "riscv64" in machine or "riscv" in machine:
        return "riscv64"
    return machine


class build_ext(build_ext_orig):
    """build_ext subclass that isolates each extension's object files into a
    unique subdirectory of build_temp.

    build_temp is backed by threading.local so parallel workers never see
    each other's value between the set and the first read inside
    build_ext_orig.build_extension() -> compiler.compile(output_dir=...).

    All source-file subdirectories are pre-created before compilation starts
    so that macOS clang's atomic-rename strategy (.tmp -> .o) never encounters
    a missing target directory.
    """

    @property
    def build_temp(self):
        # Per-thread override takes priority; fall back to the base value that
        # finalize_options / the setuptools machinery wrote on the main thread.
        return getattr(_build_temp_local, "value", None) or self.__dict__.get(
            "_build_temp_base", ""
        )

    @build_temp.setter
    def build_temp(self, value):
        # Keep both the thread-local and a shared base so the main-thread /
        # non-parallel code paths continue to work correctly.
        _build_temp_local.value = value
        self.__dict__["_build_temp_base"] = value

    def build_extensions(self):
        # Pre-compile yyjson.c as C code before C++ extensions need it
        import shutil
        import subprocess

        # Resolve C compiler: respect CC environment variable, otherwise prefer clang/gcc/cc from PATH.
        # Fall back to "cc" as a last resort so CI that uses e.g. "cc" or has CC set will work.
        compiler = (
            os.environ.get("CC")
            or shutil.which("clang")
            or shutil.which("gcc")
            or shutil.which("cc")
            or "cc"
        )

        os.makedirs("build/temp", exist_ok=True)
        yyjson_obj = "build/temp.yyjson.o"
        yyjson_src = "third_party/yyjson/src/yyjson.c"
        if not os.path.exists(yyjson_obj) or os.path.getmtime(yyjson_src) > os.path.getmtime(
            yyjson_obj
        ):
            print(f"Pre-compiling {yyjson_src} to {yyjson_obj} using compiler: {compiler}")
            result = subprocess.run(
                [
                    compiler,
                    "-O3",
                    "-std=c11",
                    "-Wno-unused-function",
                    "-Ithird_party/yyjson/src",
                    "-c",
                    yyjson_src,
                    "-o",
                    yyjson_obj,
                ],
                check=False,
                capture_output=True,
                text=True,
            )
            if result.returncode != 0:
                print(f"Error compiling yyjson with {compiler}: {result.stderr}")
            else:
                print(f"Successfully compiled yyjson to {yyjson_obj}")

        # Standalone mimalloc (vendored, third_party/mimalloc = v3.3.2), built as a
        # SEPARATE shared library shipped as package data in draken/ — linked into
        # NOTHING. draken itself still uses the system allocator (draken/core/alloc.h);
        # this .so is inert until a deployment activates it via LD_PRELOAD.
        #
        # This is NOT the bundling that got mimalloc removed before. That failed two
        # ways: statically linked per-module (cross-module free UB) and as a load-time
        # dependency of our extensions (heap corruption when a foreign lib like
        # pyarrow had already allocated via glibc). This ships an independent .so that
        # nothing links or dlopens. Under LD_PRELOAD, ld.so makes it the single
        # process-wide allocator from exec — before the interpreter, before any
        # foreign lib — so neither failure mode can occur (validated: full ClickBench
        # battery completes vs glibc OOM). Fixes glibc per-thread-arena fragmentation
        # OOM under the multi-threaded native engine. Path: draken.preload_library_path().
        _mi_ext = "dylib" if platform.system() == "Darwin" else "so"
        _mi_out = os.path.join("draken", "libmimalloc.%s" % _mi_ext)
        _mi_src = "third_party/mimalloc/src/static.c"
        _mi_shared = ["-dynamiclib"] if platform.system() == "Darwin" else ["-shared", "-pthread"]
        if not os.path.exists(_mi_out) or os.path.getmtime(_mi_src) > os.path.getmtime(_mi_out):
            print("Building standalone mimalloc -> %s using compiler: %s" % (_mi_out, compiler))
            _mi_res = subprocess.run(
                [
                    compiler,
                    "-O2",
                    "-DNDEBUG",
                    "-DMI_MALLOC_OVERRIDE",  # export malloc/free so LD_PRELOAD interposes
                    "-fPIC",
                    *_mi_shared,
                    "-Ithird_party/mimalloc/include",
                    _mi_src,
                    "-o",
                    _mi_out,
                ],
                check=False,
                capture_output=True,
                text=True,
            )
            # Fail loud: a wheel that silently omits the preload lib would leave
            # deployments pointing LD_PRELOAD at a missing file (§1 fail fast).
            if _mi_res.returncode != 0:
                raise RuntimeError("Failed to build standalone mimalloc: %s" % _mi_res.stderr)
            print("Successfully built %s" % _mi_out)

        # libcurl is already built at module initialization time
        super().build_extensions()

    def build_extension(self, ext):
        orig_base = self.__dict__.get("_build_temp_base", "") or ""
        safe_name = ext.name.replace(".", "_")
        per_ext_build_temp = os.path.join(orig_base, safe_name)
        os.makedirs(per_ext_build_temp, exist_ok=True)

        # Pre-create every source-mirrored subdirectory so macOS clang's
        # atomic rename (.tmp -> .o) never encounters a missing directory.
        for src in ext.sources:
            subdir = os.path.join(per_ext_build_temp, os.path.dirname(src))
            if subdir:
                os.makedirs(subdir, exist_ok=True)

        # Mixed C/C++ extension fix: pre-compile .c sources with C_FLAGS so they
        # never receive -std=c++20, which clang rejects for C compilation units.
        # Only triggered when a C++ extension (language="c++") contains .c sources.
        c_sources = [s for s in ext.sources if s.lower().endswith(".c")]
        if c_sources and getattr(ext, "language", "") == "c++":
            # Build C-compatible compile args: start from C_FLAGS, then append
            # any extension-specific args that are not C++-standard flags.
            c_extra = [
                a
                for a in (ext.extra_compile_args or [])
                if not a.startswith("-std=") and not a.startswith("/std:")
            ]
            c_compile_args = list(C_FLAGS) + c_extra
            include_dirs = list(ext.include_dirs or []) + list(self.include_dirs or [])
            macros = list(ext.define_macros or [])
            # compile() returns the list of object file paths it created.
            c_objs = self.compiler.compile(
                c_sources,
                output_dir=per_ext_build_temp,
                macros=macros,
                include_dirs=include_dirs,
                extra_postargs=c_compile_args,
            )
            # Fold the pre-compiled objects into extra_objects so the linker sees
            # them, and remove the .c sources so they are not compiled again.
            ext.extra_objects = list(ext.extra_objects or []) + list(c_objs)
            ext.sources = [s for s in ext.sources if not s.lower().endswith(".c")]

        # Point this thread's build_temp at the per-extension directory.
        # Other threads each maintain their own value and are unaffected.
        prev = getattr(_build_temp_local, "value", None)
        _build_temp_local.value = per_ext_build_temp
        try:
            # Every language, not just C++: a C extension left without LD_EXTRA links
            # without -s and ships full DWARF (0.9.180's planner modules: 124 MiB).
            if is_linux():
                # Append only what is not already present. Most extensions set
                # extra_link_args=LD_EXTRA at definition time, so a blind append
                # passed every flag twice. That was merely redundant for
                # -static-libstdc++/--exclude-libs, but ld rejects a REPEATED
                # --version-script outright ("anonymous version tag cannot be
                # combined with other version tags"), which would break the
                # C++-runtime hiding below. Dedupe, preserving order.
                _existing = list(getattr(ext, "extra_link_args", []))
                ext.extra_link_args = _existing + [a for a in LD_EXTRA if a not in _existing]
            # Every extension, every platform: many macOS extensions carry no
            # extra_link_args, and an instrumented object linked without the
            # profile runtime fails to import.
            if OPTERYX_ENABLE_COVERAGE and not is_win():
                ext.extra_link_args = list(ext.extra_link_args or []) + ["-fprofile-instr-generate"]
            super().build_extension(ext)
        finally:
            _build_temp_local.value = prev


arch = detect_architecture()
CPP_FLAGS = ["-O3", "-std=c++20"]
C_FLAGS = ["-O3", "-std=c11"]

# Optional build-time optimizations (LTO / PGO) are gated by environment
# variables so CI/release automation can enable them without changing
# developer's local build defaults.
OPTERYX_ENABLE_LTO = os.environ.get("OPTERYX_ENABLE_LTO", "0").lower() in ("1", "true", "yes")
OPTERYX_ENABLE_PGO = os.environ.get("OPTERYX_ENABLE_PGO", "0").lower() in ("1", "true", "yes")
OPTERYX_PGO_PHASE = os.environ.get("OPTERYX_PGO_PHASE", "generate").lower()  # 'generate' or 'use'
# The Artifact Registry (GAR) aarch64 wheel targets the n4a fleet (Axion / Neoverse N3,
# SVE2 at 128 bits); the PyPI aarch64 wheel stays at the armv8-a+crc+aes floor.
OPTERYX_TARGET_SVE2 = os.environ.get("OPTERYX_TARGET_SVE2", "0").lower() in ("1", "true", "yes")
INCLUDE_DEBUG_SYMBOLS_IN_COMPILED_CODE = (
    os.environ.get("INCLUDE_DEBUG_SYMBOLS_IN_COMPILED_CODE", "NO").upper() == "YES"
)

if is_win():
    CPP_FLAGS = ["/O2", "/std:c++20"]
    C_FLAGS = ["/O2"]  # MSVC supports C11 by default in modern versions
    # MSVC LTO (link-time code generation)
    if OPTERYX_ENABLE_LTO:
        CPP_FLAGS.append("/GL")
        # linker flag /LTCG will be added via extra_link_args when needed
elif is_linux():
    CPP_FLAGS.append("-fvisibility=default")
    C_FLAGS.append("-fvisibility=default")

# The planner's estimator arithmetic (Distogram, selectivity, the statistics
# propagators) must give the same answer on every target: clang fuses a*b+c
# into one FMA on ARM by default and x86 builds do not, so the same estimate
# differed by ULPs across platforms. Extensions compiling estimator code add
# these flags. (MSVC's /fp:precise does not contract.)
ESTIMATOR_FP_FLAGS = [] if is_win() else ["-ffp-contract=off"]

# Free-threaded CPython (PEP 703, e.g. 3.14t). When the build interpreter has
# the GIL disabled, nanobind must be compiled with NB_FREE_THREADED so its
# internal registries use atomic refcounts and per-object locks, and so each
# NB_MODULE declares itself free-threading-safe (otherwise importing it forces
# the GIL back on). The macro must be applied consistently to nb_combined.cpp
# AND every translation unit that includes nanobind headers, so it lives in the
# shared CPP_FLAGS. On a regular (GIL) build Py_GIL_DISABLED is unset and we add
# nothing — the standard build path is untouched.
FREE_THREADED_BUILD = bool(_sysconfig.get_config_var("Py_GIL_DISABLED"))
if FREE_THREADED_BUILD:
    CPP_FLAGS.append("-DNB_FREE_THREADED")

# PGO support (opt-in). The CI/release pipeline may run a profile-generate
# build followed by exercising the binary and then a profile-use rebuild.
# Cython writes the compile args into each generated file's header, so the use phase's flags
# shift every line: a line-only mismatch (CFG checksum intact) must not be fatal.
_pgo_use = ["-fprofile-use", "-fprofile-correction", "-Wno-error=coverage-mismatch"]
if OPTERYX_ENABLE_PGO and not is_win():
    if OPTERYX_PGO_PHASE == "generate":
        CPP_FLAGS.append("-fprofile-generate")
        C_FLAGS.append("-fprofile-generate")
    elif OPTERYX_PGO_PHASE == "use":
        CPP_FLAGS.extend(_pgo_use)
        C_FLAGS.extend(_pgo_use)


# Linux: the C++ runtime is linked DYNAMICALLY — one libstdc++ per process.
#
# ⛔ Do NOT bring back -static-libstdc++/-static-libgcc here. Static linking
# gave all 63 extensions a PRIVATE copy of the C++ runtime, and that is a bug
# class, not a hardening measure. Two production-grade crashes came out of it:
#
#  1. The every-GCS-query SIGSEGV (regressed in 0.9.54, diagnosed 2026-08-06).
#     manylinux wheels use the pre-C++11 COW string ABI; every .so carried its
#     own hidden _S_empty_rep_storage singleton while the weak _ZNSs* member
#     functions interposed across .so. pool_reader's footer parse
#     (ReadParquetMetadataFromBuffer) ran std::string code bound into
#     draken_native.so, the singleton address check in _M_dispose/_M_mutate
#     mismatched, and the "immortal" empty rep was operator-deleted: SIGSEGV
#     in free/_ZdlPv on EVERY GCS query (local parquet takes a different
#     footer path, which is why dev boxes never saw it). No per-.so fix works:
#     a version script localizing _ZNSs* stops the interposition but leaves N
#     singleton copies, and any std::string created in one .so and destroyed
#     in another (DecodedColumn.type / error_message, TestBloomFilterBytes,
#     ...) still frees static storage — verified on the x86 repro box, where
#     the localized build crashed local parquet as well. One shared runtime is
#     the only complete fix.
#  2. `import opteryx; import grpc` (any google.cloud.* import) aborted in
#     free(): cygrpc's dlopen bound half its std::string calls into our
#     exported private runtime and half into the system one.
#
# The original reason for static linking — old hosts missing newer GLIBCXX
# versions — is handled by the release pipeline: dev/build-wheels.sh runs
# `auditwheel repair`, which grafts the ONE devtoolset libstdc++ the build
# actually used into the wheel (opteryx_core.libs/) and patches rpaths, so the
# wheel is self-contained without any extension owning a private runtime.
#
# `--exclude-libs,ALL` stays: it hides symbols pulled from remaining static
# ARCHIVES (libgcc_eh.a etc. — and the whole C++ runtime again if someone
# ignores the warning above). hide_cxx_runtime.map stays as defense in depth:
# with dynamic libstdc++ our .so IMPORT the runtime instead of defining it, so
# the map's `local:` patterns match nothing — but if a static runtime ever
# sneaks back in, the map stops its export. It is `local:`-only, so PyInit_*
# and the RTLD_GLOBAL bridge symbols (draken_vector_unwrap /
# draken_vector_own_raw / draken_cast_*) keep their default exported binding —
# validated in the shipped 0.9.56 manylinux wheel, whose bridge imports
# resolve. (An earlier revert of the map blamed it for a bridge ImportError;
# that was actually the standalone rugo wheel overwriting opteryx_core's
# draken/ — see the release gate's consumer-shape check.)
_HIDE_CXX_RUNTIME_MAP = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "hide_cxx_runtime.map"
)
LD_EXTRA = (
    ["-static-libstdc++"]
    if is_mac()
    else [
        "-Wl,--exclude-libs,ALL",
        f"-Wl,--version-script={_HIDE_CXX_RUNTIME_MAP}",
    ]
)

# Enable LTO for non-Windows when requested (must be after LD_EXTRA initialization)
if OPTERYX_ENABLE_LTO and not is_win():
    CPP_FLAGS.append("-flto")
    C_FLAGS.append("-flto")
    # ensure linker uses LTO as well
    LD_EXTRA.append("-flto")

# PGO must reach the link too: a generate-phase .so linked without libgcov fails to import
# (undefined __gcov_*), and under LTO code generation (where the profile is used) runs at link.
if OPTERYX_ENABLE_PGO and not is_win():
    LD_EXTRA.extend({"generate": ["-fprofile-generate"], "use": _pgo_use}.get(OPTERYX_PGO_PHASE, []))

# AddressSanitizer (opt-in, dev only). Build the C/C++ extensions with ASAN to
# diagnose heap memory-safety bugs (overflow/use-after-free). draken_malloc uses
# system malloc, so ASAN instruments draken buffers. Run with the ASAN runtime
# preloaded (macOS: DYLD_INSERT_LIBRARIES=<clang asan dylib>) and
# ASAN_OPTIONS=detect_leaks=0. Never enabled for wheels.
OPTERYX_ENABLE_ASAN = os.environ.get("OPTERYX_ENABLE_ASAN", "0").lower() in ("1", "true", "yes")
if OPTERYX_ENABLE_ASAN and not is_win():
    _asan_flags = ["-fsanitize=address", "-fno-omit-frame-pointer", "-g"]
    CPP_FLAGS.extend(_asan_flags)
    C_FLAGS.extend(_asan_flags)
    LD_EXTRA.append("-fsanitize=address")

# ThreadSanitizer (opt-in, dev only). Build the C/C++ extensions with TSAN to
# diagnose DATA RACES on the concurrent native paths (executor fan-out, the
# io_pipeline decode pool, the shared MemoryPool, grouped-agg combine) — races
# ASAN cannot see. TSAN reports the racing accesses on ANY interleaving, whether
# or not that run crashes, so it does not need the crash to reproduce. Run with
# the TSAN runtime preloaded (macOS: DYLD_INSERT_LIBRARIES=<clang tsan dylib>).
# CPython 3.14t itself is NOT tsan-instrumented, so use a suppressions file to
# quiet Python-internal (refcount/dict) false positives and focus on opteryx/
# rugo/draken/src frames. Mutually exclusive with ASAN. Never enabled for wheels.
OPTERYX_ENABLE_TSAN = os.environ.get("OPTERYX_ENABLE_TSAN", "0").lower() in ("1", "true", "yes")
if OPTERYX_ENABLE_TSAN and not OPTERYX_ENABLE_ASAN and not is_win():
    _tsan_flags = ["-fsanitize=thread", "-fno-omit-frame-pointer", "-g"]
    CPP_FLAGS.extend(_tsan_flags)
    C_FLAGS.extend(_tsan_flags)
    LD_EXTRA.append("-fsanitize=thread")

# Source-based coverage (opt-in, dev only, clang only). Instruments every region
# with a counter, so an instrumented tree runs ~1.5-3x slower: never time it,
# never enabled for wheels. Driven by `make native-coverage`, which rebuilds
# normally afterwards. Link flag is added per extension in build_extension.
OPTERYX_ENABLE_COVERAGE = os.environ.get("OPTERYX_ENABLE_COVERAGE", "0").lower() in ("1", "true", "yes")
if OPTERYX_ENABLE_COVERAGE and not is_win():
    # Atomic counter updates: worker threads otherwise race on the same counter and
    # leave impossible (negative, shown as 18.4E) counts that read as uncovered.
    _coverage_flags = ["-fprofile-instr-generate", "-fcoverage-mapping", "-fprofile-update=atomic"]
    CPP_FLAGS.extend(_coverage_flags)
    C_FLAGS.extend(_coverage_flags)

# MSVC LTO linker flag when requested
if is_win() and OPTERYX_ENABLE_LTO:
    # '/LTCG' enables link-time code generation on MSVC
    LD_EXTRA.append("/LTCG")

if (not INCLUDE_DEBUG_SYMBOLS_IN_COMPILED_CODE and not is_win()
        and not OPTERYX_ENABLE_ASAN and not OPTERYX_ENABLE_TSAN
        and not OPTERYX_ENABLE_COVERAGE):
    # Strip at LINK time. extra_compile_args never reaches the linker, so a `-s`
    # on CPP_FLAGS/C_FLAGS is inert — the manylinux wheel shipped ~85% DWARF
    # (`-g` arrives for free via CPython's sysconfig CFLAGS). Stripping here
    # removes the debug sections and symbol table. gnu ld (manylinux, the wheel
    # target) honours -s; ld64 (macOS dev) ignores -s but strips with -Wl,-x.
    # Sanitizer builds are excluded above so race/leak reports stay readable.
    LD_EXTRA.append("-s" if not is_mac() else "-Wl,-x")

# SIMD-specific flags (deterministic baseline to avoid host-specific AVX512/etc.)
if arch == "x86_64":
    # -march=haswell sets the ISA floor (AVX2/BMI1+2/POPCNT/FMA) and implies
    # -msse4.2 -mavx2, so those are redundant. It ALSO implies -mtune=haswell,
    # which schedules for a 2013 microarchitecture; production runs on Zen/
    # Golden Cove. -mtune=generic keeps the same instruction set (no new ISA
    # requirement, so no SIGILL risk) while scheduling for modern parts.
    # -maes: neither GCC's nor clang's haswell implies AES-NI (some Haswell-era
    # Pentium/Celeron parts lack it); without it the E39 key id (draken/simd/aes128.h)
    # takes the scalar round. draken/__init__.py refuses CPUs without `aes`.
    CPP_FLAGS.extend(["-march=haswell", "-mtune=generic", "-maes"])
    C_FLAGS.extend(["-march=haswell", "-mtune=generic", "-maes"])
elif arch == "aarch64" and not is_mac():
    # armv8-a+crc+aes sets the AArch64 ISA floor. Plain armv8-a (GCC's default)
    # lacks the AES/PMULL extension, which the JSONL structural scan's
    # carry-less multiply (vmull_p64) requires. Raspberry Pi 3/4 (Cortex-A53/
    # A72 without the crypto extension) fall below this floor — see README
    # "Hardware Support". +crc gives the GCS gRPC reader hardware CRC32C
    # (src/cpp/gcs_grpc/crc32c.hpp); CRC32 is mandatory from ARMv8.1 and present
    # on every ARMv8.0 core that also has AES. Apple clang's default target
    # already includes both.
    #
    # OPTERYX_TARGET_SVE2 swaps the floor for the fleet target. armv9-a implies
    # SVE2, LSE atomics (inlined, not -moutline-atomics calls) and CRC; +aes keeps
    # PMULL, which -mcpu=neoverse-n2 alone would drop (GCC's N2 entry has no
    # crypto); +sve2-bitperm (optional in Armv9, present on N2/N3) gives the rugo
    # BDEP bit-unpack kernel. N2, not N3: the ubuntu-24.04-arm CI runners are Cobalt 100 (N2) and
    # must run the wheel's tests natively. -msve-vector-bits=128 makes SVE code
    # correct ONLY at VL=128, so simd_probe refuses any other CPU at import.
    _arm_target = (
        ["-march=armv9-a+aes+sve2-bitperm", "-mtune=neoverse-n2", "-msve-vector-bits=128"]
        if OPTERYX_TARGET_SVE2
        else ["-march=armv8-a+crc+aes", "-mtune=generic"]
    )
    CPP_FLAGS.extend(_arm_target)
    C_FLAGS.extend(_arm_target)
elif arch == "arm" and not is_mac():
    # 32-bit ARM needs explicit NEON; AArch64 already guarantees it.
    CPP_FLAGS.append("-mfpu=neon")
elif arch == "riscv64":
    # rv64gcv: G (IMAFD+Zicsr+Zifencei) + C (compressed) + V (vector).
    # Enables __riscv_vector and the RVV intrinsic headers.
    CPP_FLAGS.extend(["-march=rv64gcv"])
    C_FLAGS.extend(["-march=rv64gcv"])

# Common warning suppressions
WARNING_FLAGS = [
    "-Wno-unused-function",
    "-Wno-unreachable-code-fallthrough",
    "-Wno-sign-compare",
    "-Wno-unused-command-line-argument",
]
CPP_FLAGS.extend(WARNING_FLAGS)
C_FLAGS.extend(WARNING_FLAGS)

if OPTERYX_TARGET_SVE2 and not (arch == "aarch64" and is_linux()):
    raise RuntimeError(
        f"OPTERYX_TARGET_SVE2 is only valid for Linux aarch64 builds (this build: {arch}, {platform.system()})"
    )

# opteryx.compiled.simd_probe holds the import-time ISA guard, so an SVE2 build compiles
# it at the floor: on a CPU without SVE2 the guard must print why, not die of SIGILL.
PROBE_CPP_FLAGS = (
    [f for f in CPP_FLAGS if f not in _arm_target]
    + ["-march=armv8-a+crc+aes", "-mtune=generic", "-DOPTERYX_SVE2_VL128_BUILD"]
    if OPTERYX_TARGET_SVE2
    else CPP_FLAGS
)

# Include directories
include_dirs = [
    ".",  # repo root for Cython cimport (draken.core.buffers etc.)
    "src/cpp",
    "draken/simd",  # shared SIMD layer (simd_hash/simd_env/cpu_features/simd_dispatch)
                    # — draken-owned so draken (and skene) never reach into src/cpp
    "src/c",
    "draken",  # new draken C++-first headers (quote-include "core/buffers.h")
    "tyran/include",  # the regex library's runtime headers ("tyran/matcher.h")
    "draken/core",  # draken C++ headers, quote-include form (e.g. #include "buffers.h")
    "third_party/mabel",  # base64.pxd's quote-include form ("base64/_base64.h")
    "third_party/mabel/base16",  # vendored mabel codecs: the C libraries live at the
    "third_party/mabel/base64",  # repo root (opteryx-free, so draken kernels and the
    "third_party/mabel/base85",  # standalone rugo wheel can use them); opteryx's own
                                 # Cython wrappers stay under opteryx/third_party/mabel.
    "third_party/mabel/carchar",
    "third_party/mabel/medius",
    "third_party/mabel/parvi",
    "third_party/fastfloat",
    "third_party/fastfloat/fast_float",
    "rugo/src/parquet",
    "third_party/yyjson/src",
    "third_party/re2",
    "third_party/cyan4973",
    "third_party/tdigest-c/src",
    "third_party/ulfjack/ryu",
    "third_party/jkjeon/include",  # dragonbox: shortest float digits (value_format.hpp)
    "third_party/nanobind",
    "third_party/crypto",
    "third_party/bshoshany",
    "third_party/moodycamel",
    "third_party/boost_math",  # E.3: vendored boost::math headers (round via 2^52 trick)
    "third_party/utf8h",  # E.26: sheredom/utf8.h single-header UTF-8 library
    "third_party/pcg",  # vendored PCG PRNG — RANDOM/NORMAL native kernels
    "third_party/ankerl",  # ankerl::unordered_dense v5.3.1 (MIT) — dense hash map/set
]

# Common SIMD / environment C++ sources used by multiple extensions
COMMON_SIMD_SOURCES = [
    "draken/simd/simd_env.cpp",
    "draken/simd/cpu_features.cpp",
    "src/cpp/simd_search.cpp",
]


# The part of libzstd its compressor and its decompressor both need.
_ZSTD_COMMON_SOURCES = [
    "third_party/zstd/common/entropy_common.cpp",
    "third_party/zstd/common/fse_decompress.cpp",
    "third_party/zstd/common/zstd_common.cpp",
    "third_party/zstd/common/zstd_xxhash.cpp",
    "third_party/zstd/common/error_private.cpp",
]


def get_wasm_zstd_decompress_sources():
    """libzstd's decompressor, for rugo's WebAssembly build (rugo/wasm/build.sh) ONLY.

    Native extensions decode with third_party/mabel/zstd, which is 64-bit only, and must
    not link this (tests/rugo/test_no_libzstd_decoder.py)."""
    return _ZSTD_COMMON_SOURCES + [
        "third_party/zstd/decompress/zstd_decompress.cpp",
        "third_party/zstd/decompress/zstd_decompress_block.cpp",
        "third_party/zstd/decompress/huf_decompress.cpp",
        "third_party/zstd/decompress/zstd_ddict.cpp",
    ]


def get_text_writer_cast_sources():
    """draken batch cast-to-string kernels (int/bool/date/timestamp) used by the
    rugo CSV/JSONL writers, plus their deps (ryu's d2fixed for the fixed-precision
    float caster symbols; shortest float text is header-only dragonbox)."""
    return [
        "draken/ops/kernels/cast_numeric.cpp",
        "draken/ops/kernels/cast_temporal.cpp",
        "draken/ops/kernels/result_helpers.cpp",
        "draken/core/vector_alloc.cpp",
        "third_party/ulfjack/ryu/d2fixed.c",
    ]


def get_zstd_compress_sources():
    """Return the vendored zstd COMPRESSION sources (single-threaded; no zstdmt,
    so no pool/threading deps). Compiled as C++ — byte-identical to upstream
    zstd 1.5.7 lib/compress/*.c, renamed .cpp like the decompress set. Includes
    the common files it needs.

    Canonical single copy lives under ``third_party/zstd`` (shared by both wheels)."""
    ZSTD = "third_party/zstd"
    names = [
        "zstd_compress",
        "zstd_compress_literals",
        "zstd_compress_sequences",
        "zstd_compress_superblock",
        "fse_compress",
        "huf_compress",
        "hist",
        "zstd_double_fast",
        "zstd_fast",
        "zstd_lazy",
        "zstd_ldm",
        "zstd_opt",
        # New in 1.5.7: zstd_compress.c includes zstd_preSplit.h and calls into
        # it unconditionally, so it is not optional for a compress-capable build.
        "zstd_preSplit",
    ]
    return _ZSTD_COMMON_SOURCES + [f"{ZSTD}/compress/{n}.cpp" for n in names]


def get_lz4_vendor_sources():
    """Return vendored lz4 block-codec sources (canonical copy: third_party/lz4)."""
    return ["third_party/lz4/lz4.c"]


def get_parquet_vendor_sources():
    """Return the snappy and mabel zstd sources to build into a parquet extension.

    We only compile the minimal snappy sources we need for decompression. The
    vendor code is included inside the project, so
    building them into the extension avoids linking to system libraries and
    avoids runtime missing symbol errors.
    """
    vendor_sources = []

    # Snappy sources (minimal subset for decompress). Vendored in third_party.
    snappy_sources = [
        "third_party/snappy/snappy.cc",
        "third_party/snappy/snappy-sinksource.cc",
        "third_party/snappy/snappy-stubs-internal.cc",
    ]
    vendor_sources.extend(snappy_sources)

    # Our own zstd decoder, which compression.cpp calls for parquet pages.
    vendor_sources.append("third_party/mabel/zstd/mabel_zstd.cpp")
    return vendor_sources


# The shared parquet extension links NOTHING beyond LD_EXTRA.
#
# It is built without RUGO_ENABLE_HTTP (only opteryx_core's own parquet/
# http_client extensions define it), so the remote-read path — the only thing
# that ever wanted OpenSSL — is compiled out here. This object references zero
# libcrypto symbols in either wheel.
#
# It previously force-linked `-Wl,--no-as-needed -lcrypto` purely so a CI `ldd`
# check could assert the library's presence. That made auditwheel vendor a 2.6MB
# libcrypto into the standalone rugo wheel and gave it a hard OpenSSL runtime
# dependency — for a library whose whole pitch is being small and dependency
# free. opteryx_core's genuine crypto need is unaffected: it comes from
# resolve_libcurl() (static libcurl + -lssl -lcrypto) on the extensions that
# actually call it.
parquet_link_args = []

def draken_rugo_extensions(parquet_created_by):
    """The draken + rugo Extension objects, shared verbatim by both wheels.

    ``parquet_created_by`` is the string baked into the parquet footer's
    ``created_by`` field — it differs per wheel (the opteryx_core build passes
    its version, the rugo wheel passes its own), so it is the one parameter.

    Returns un-cythonized Extension objects; the caller runs ``cythonize``.
    """
    return [
        # Draken nanobind binding (Milestone B.1): Vector handle + Morsel + int64 ingestion.
        # nanobind + vector_alloc globals (owned buffers use the system allocator via
        # draken/core/alloc.h — mimalloc removed, see build_extensions).
        #
        # draken ships as ONE extension .so. Besides PyInit_draken_native it carries the
        # Cython modules below, each with its own PyInit_<name>:
        #   draken.vectors.vector, draken.vectors.bool_vector, draken.morsels.morsel,
        #   draken.morsels.sort, draken.ops.kernels._kernel_registry
        # draken/__init__.py registers them from this file (ExtensionFileLoader) right
        # after the RTLD_GLOBAL load, so their dotted names and .pxd surfaces are
        # unchanged for every cimport/import consumer. Because there is more than one
        # .pyx here, cythonize infers each module name from its PATH (package
        # __init__ files), not from this Extension's name — so each .pyx must be named
        # after its module (vector.pyx pairs with vector.pxd) and every directory on
        # the path must be a real package.
        #
        # Their draken symbols (draken_vector_*, cxx_*_c, simd_hash_i64, kernel_*)
        # resolve at static link time — they used to be separate .so files linked
        # -undefined dynamic_lookup, where a missing symbol was a crash at first call.
        Extension(
            "draken.draken_native",
            sources=[
                "draken/vectors/vector.pyx",
                "draken/vectors/bool_vector.pyx",
                "draken/morsels/morsel.pyx",
                "draken/morsels/sort.pyx",
                "draken/ops/kernels/_kernel_registry.pyx",
                # Draken ABI guard (Milestone A.1): forces the frozen buffers.h
                # static_asserts (sizeof==40, per-field offsets, DrakenType tag pins)
                # and the retired-tag #errors to run on every build — silent ABI drift
                # becomes a build break.
                "draken/core/_abi_guard.cpp",
                "draken/draken_native.cpp",
                # The Python-free half of the old draken_native.cpp: VectorOwner
                # ops and the native morsel ops + their extern "C" ABI
                # (morsels/cxx_morsel_c.h, core/draken_capi.h). Draken must execute
                # without Python (CLAUDE.md §1/§2), so it never includes
                # <Python.h>; same .so, same RTLD_GLOBAL resolution as before.
                # One TU on purpose — see the note at the top of the file.
                "draken/morsels/cxx_morsel_ops.cpp",
                # Gryponyx's process keys: draken_native is their only home.
                "draken/ops/key_id128_keys.cpp",
                "draken/core/vector_alloc.cpp",
                # The process memory account (core/mem_account.h). draken_native is
                # its ONLY home: every other extension resolves draken_mem_* from
                # here at load (RTLD_GLOBAL), so the process holds one account.
                # Never add it to a consumer's sources.
                "draken/core/mem_account.cpp",
                # The slab pool behind draken_malloc's large tier (core/slab_pool.h):
                # one reservation per process, so the same single-home rule.
                "draken/core/slab_pool.cpp",
                # The cross-query decompressed parquet chunk cache (core/chunk_cache.h),
                # same single-home rule: rugo's decoder (pool_reader, rugo_native)
                # resolves draken_cc_* from here. Never add it to a consumer.
                "draken/core/chunk_cache.cpp",
                "draken/core/bitmap_ops.cpp",  # E.21: bitmap operations for bytecode VM
                "draken/core/lazy_region.cpp",  # lazy branch evaluation: row selection / narrow / scatter
                "draken/core/element_domain.cpp",  # array lambdas: element domain + TRANSFORM fold
                # bool_vector_from_bits — the CPython-returning bridge that used
                # to live in bitmap_ops.cpp. Split out so core/bitmap_ops.h stays
                # free of <Python.h> (CLAUDE.md §2/§5). Same .so, same
                # RTLD_GLOBAL resolution as before.
                "draken/vectors/_bool_vector_bridge.cpp",
                "draken/core/frame_arena.cpp",  # per-frame allocator for native eval engine
                # docs/EXECUTION_TRACING_DESIGN.md: the ONE compiled home of the shared
                # execution-tracer state (draken/core/trace.hpp) — rugo (pool_reader.so)
                # and the opteryx engine (_operators.so) are separate .so's and must not
                # each get their own copy (the BS::thread_pool trap; see
                # draken/core/trace_bridge_c.h). Belongs in THIS extension so it is
                # loaded RTLD_GLOBAL by draken/__init__.py alongside draken_vector_unwrap
                # et al.
                "draken/core/trace_bridge.cpp",
                "draken/ops/compare_dv.cpp",  # arena-backed compare entry point
                "draken/ops/arithmetic_dv.cpp",  # arena-backed arithmetic entry point
                # Phase 9a: C kernel ABI implementations
                "draken/ops/kernels/error_handling.cpp",
                "draken/ops/kernels/result_helpers.cpp",  # Phase 9c: string VecResult builder
                "draken/ops/kernels/kernel_registry.cpp",
                "draken/ops/kernels/cast_numeric.cpp",
                "draken/ops/kernels/cast_string.cpp",
                "draken/ops/kernels/cast_temporal.cpp",
                "draken/ops/kernels/cast_dispatch.cpp",
                "draken/ops/kernels/extraction.cpp",
                "draken/ops/kernels/binary_op_other.cpp",
                "draken/ops/kernels/binary_op_temporal.cpp",
                "draken/ops/kernels/binop_dispatch.cpp",  # P9.1: unified draken_binop (canonical binop kernel)
                "draken/ops/kernels/function_kernels.cpp",  # Phase 9a-fn: scalar function kernels (C ABI)
                "draken/ops/kernels/string_trim.cpp",  # Phase 9a-fn: TRIM/LTRIM/RTRIM (C ABI)
                "draken/ops/kernels/string_reverse_initcap.cpp",  # Phase 9a-fn: REVERSE/INITCAP (C ABI)
                "draken/ops/kernels/string_pad.cpp",  # Phase 9a-fn: LPAD/RPAD (C ABI)
                "draken/ops/kernels/string_replace_soundex.cpp",  # Phase 9a-fn: REPLACE/SOUNDEX (C ABI)
                "draken/ops/kernels/string_humanize.cpp",  # Phase 9a-fn: HUMANIZE (C ABI)
                "draken/ops/kernels/function_hash_encoding.cpp",  # Phase 9a-fn: MD5/SHA* (C ABI)
                "draken/ops/kernels/function_codec.cpp",  # Phase 9a-fn: HEX/BASE64/BASE85 ENCODE/DECODE (C ABI)
                "draken/ops/kernels/function_array_json.cpp",  # Phase 9a-fn: JSONB_OBJECT_KEYS (C ABI)
                "draken/ops/kernels/function_json_validate.cpp",  # SQL:2016 IS [NOT] JSON (C ABI, no yyjson)
                "draken/ops/kernels/function_temporal.cpp",  # Phase 9a-fn: FROM_UNIXTIME (C ABI)
                "draken/ops/kernels/function_numeric.cpp",  # Phase 9a-fn: POWER/LOG/TRUNC (C ABI)
                "draken/ops/kernels/function_string_extra.cpp",  # Phase 9a-fn: OCTET_LENGTH/POSITION/LEVENSHTEIN/TO_ASCII (C ABI)
                "draken/ops/kernels/function_null_conditional.cpp",  # Phase 9a-fn: COALESCE/IFNULL/IFNOTNULL/IIF (C ABI)
                "draken/ops/kernels/function_vector_distance.cpp",  # Phase 9a-fn: EMBED/COSINE_SIMILARITY/COSINE_DISTANCE (C ABI)
                "draken/ops/kernels/function_rlike.cpp",  # RLIKE/NOT RLIKE over a plan-time-compiled DFA blob (C ABI, no RE2)
                "draken/ops/kernels/function_regexp.cpp",  # REGEXP_REPLACE/EXTRACT/COUNT over a compiled tyran program (C ABI)
                # tyran's runtime half (no RE2, no dependencies): the regex matcher
                # behind function_rlike.cpp and function_regexp.cpp.
                "tyran/src/program.cpp",
                "tyran/src/matcher.cpp",
                "draken/ops/kernels/function_like_any.cpp",  # LIKE ANY/ILIKE ANY over a plan-time-compiled matcher blob (C ABI, no RE2)
                # Vendored digest cores backing function_hash_encoding.cpp. Headers are
                # already on include_dirs ("third_party/crypto"); the impls must be
                # listed here or the kernels fail to link.
                "third_party/crypto/md5.cpp",
                "third_party/crypto/sha1.cpp",
                "third_party/crypto/sha2.cpp",
                "third_party/crypto/sha512.cpp",
                # Vendored mabel base16 (digest->hex via bintob16_lower, and
                # function_codec.cpp's HEX_ENCODE/DECODE; unity build, _base16.c
                # #includes the dispatch + per-arch SIMD sources — only _base16.c
                # goes on the source list, see third_party/mabel/base16/_base16.c).
                "third_party/mabel/base16/_base16.c",
                # Vendored mabel base64 backing function_codec.cpp's BASE64_ENCODE/
                # DECODE (NOT a unity build: list every per-arch source, matching
                # setup.py's opteryx.third_party.mabel.base64 extension).
                "third_party/mabel/base64/_base64.c",
                "third_party/mabel/base64/_base64_dispatch.c",
                "third_party/mabel/base64/_base64_neon.c",
                "third_party/mabel/base64/_base64_avx2.c",
                "third_party/mabel/base64/_base64_rvv.c",
                # Vendored mabel base85 (scalar-only by design) backing
                # function_codec.cpp's BASE85_ENCODE/DECODE.
                "third_party/mabel/base85/_base85.c",
                # Milestone C.1: hash op depends on simd_hash_i64 / simd_mix_hash.
                "draken/simd/simd_hash.cpp",
                "draken/simd/simd_env.cpp",
                "draken/simd/cpu_features.cpp",
                # draken_native is the single compiled home of the shared SIMD layer
                # for the draken unit (simd_hash / simd_env / cpu_features above).
                # Other units (rugo, skene, opteryx) either compile their own copy or
                # resolve these through the RTLD_GLOBAL load in draken/__init__.py.
                #
                # src/cpp/simd_search.cpp is deliberately NOT here. Nothing in draken
                # references simd_search_substring — it was carried by all four of the
                # old separate draken Cython modules as dead weight, and adding it here
                # merely moved the waste (the linker dead-stripped it; draken_native
                # exported no simd_search symbol). Other units (opteryx strings /
                # vector_ops, rugo) use it and compile it themselves.
                #
                # src/cpp/simd_bitops.cpp used to duplicate `simd_popcount` here and
                # is now deleted. draken/core/bitmap_ops.cpp's is canonical: draken
                # must not depend on opteryx's src/cpp, every caller already declares
                # it through draken's headers (core/bitmap_ops.h, vectors/vector.pxd,
                # vectors/bool_vector.pxd), and it is word-wide
                # (__builtin_popcountll) with a __builtin_popcount tail — strictly
                # better than the 256-entry LUT tail simd_bitops used. No duplicate
                # symbol remains, and which implementation runs no longer depends on
                # .so load order.
                "third_party/ulfjack/ryu/d2fixed.c",
                # extraction.cpp's `->`/`->>` kernels parse with yyjson.
                "third_party/yyjson/src/yyjson.c",
                "third_party/nanobind/src/nb_combined.cpp",
            ],
            include_dirs=include_dirs
            + [
                "draken/core",  # quote-include "buffers.h" from within draken/
                "src/cpp",  # simd_hash.h, simd_dispatch.h, cpu_features.h
                "third_party/nanobind/src",
                "third_party/nanobind/ext/robin_map/include",
                "third_party/usearch/fp16/include",  # fp16 IEEE half-precision conversion (D.11)
            ],
            extra_compile_args=CPP_FLAGS + ["-fno-strict-aliasing", "-DNB_COMPACT_ASSERTIONS"],
            extra_link_args=LD_EXTRA,
            language="c++",
            depends=[
                "draken/core/buffers.h",
                "draken/core/alloc.h",
                "draken/core/vector_alloc.h",
                "draken/core/unicode_lowercase.h",
                "draken/ops/kernels/utf8_ci_match.h",
                "draken/core/trace.hpp",
                "draken/core/trace_bridge_c.h",
                "draken/ops/hash.h",
                "draken/simd/simd_hash.h",
                # Phase 9a: kernel ABI headers
                "draken/ops/kernels/c_kernel_abi.h",
                "draken/ops/kernels/error_handling.h",
                "draken/ops/kernels/result_helpers.h",
                "draken/ops/kernels/kernel_registry.h",
                "draken/ops/kernels/kernel_context.h",
                "draken/ops/kernels/cast_kernels.h",
                "draken/ops/kernels/binary_op_kernels.h",
                "draken/ops/kernels/extraction_kernels.h",
                "draken/core/vector_owner_ops.h",
                "draken/core/draken_capi.h",
                "draken/vectors/_vector_bridge.h",
                "draken/morsels/cxx_morsel.h",
                "draken/morsels/cxx_morsel_ops.h",
                "draken/morsels/cxx_morsel_c.h",
                "draken/morsels/cxx_hash.h",
                "draken/morsels/cxx_ordinal.h",
                "draken/core/string_slot.h",
                "draken/core/vergesort.h",
                "draken/morsels/sort.hpp",
                "draken/interop/value_format.hpp",
                "draken/logical_type.h",
                "draken/ops/json_extract.h",
                "draken/ops/json_path.h",
                "draken/ops/string_result.h",
                "draken/ops/string_subscript.h",
            ],
            # Every PyInit in this .so (setuptools only exports PyInit_<ext name> on
            # platforms that need an explicit export list).
            export_symbols=[
                "PyInit_draken_native",
                "PyInit_vector",
                "PyInit_bool_vector",
                "PyInit_morsel",
                "PyInit_sort",
                "PyInit__kernel_registry",
            ],
        ),
        # Single consolidated rugo extension — all six readers/writers in one .so.
        # Eliminates cross-.so symbol lookup for draken bridge functions
        # (draken_vector_own_raw, draken_vector_own_string, etc.).
        Extension(
            "rugo.rugo_native",
            sources=(
                [
                    "rugo/src/rugo_native.pyx",
                    # parquet reader C++ sources
                    "rugo/src/parquet/metadata.cpp",
                    "rugo/src/parquet/decode_encodings.cpp",
                    "rugo/src/parquet/decode_page.cpp",
                    "rugo/src/parquet/page_index.cpp",
                    "rugo/src/parquet/decode_column.cpp",
                    "rugo/src/parquet/decode.cpp",
                    "rugo/src/parquet/parallel_read.cpp",
                    "rugo/src/parquet/compression.cpp",
                    # miniz raw-DEFLATE inflate (tinfl_decompress): the gzip stream
                    # decoder of the JSONL / CSV readers (compression/stream_decompress.hpp).
                    # Self-contained in this TU (no malloc, no other miniz object needed).
                    "third_party/miniz/miniz_tinfl.cpp",
                    "rugo/src/parquet/bloom_filter.cpp",
                    # Group leaves -> JSON text: read_parquet folds a VARIANT with it
                    # (variant_fold.hpp). yyjson and mabel base64 resolve from draken_native.
                    "rugo/src/parquet/nested_json.cpp",
                    # DecodedColumn -> owned Draken buffers (pure C++) and its
                    # Python edge (wrap_parquet_column); the edge is rugo_native only.
                    "rugo/src/parquet/column_materialize.cpp",
                    "rugo/src/parquet/_parquet_column_wrap.cpp",
                    "draken/simd/cpu_features.cpp",
                    "src/cpp/disk_io.cpp",
                    "draken/core/vector_alloc.cpp",
                    # jsonl reader C++ sources
                    "rugo/src/jsonl/core/structural_scan.cpp",
                    "rugo/src/jsonl/core/interpreter.cpp",
                    "rugo/src/jsonl/core/value_parser.cpp",
                    "rugo/src/jsonl/core/field_span.cpp",
                    "rugo/src/jsonl/core/jsonl_reader.cpp",
                    "rugo/src/jsonl/core/column_builder.cpp",
                    # Python edge of the column builder (wrap_column); rugo_native only.
                    "rugo/src/jsonl/_jsonl_column_wrap.cpp",
                    "draken/simd/simd_env.cpp",
                    "src/cpp/simd_search.cpp",
                    # csv reader C++ sources
                    "rugo/src/csv/core/csv_scan.cpp",
                    "rugo/src/csv/core/csv_row_map.cpp",
                    "rugo/src/csv/core/csv_column_builder.cpp",
                    # Python edge of the CSV column builder (wrap_csv_column); rugo_native only.
                    "rugo/src/csv/_csv_column_wrap.cpp",
                    # explicit_schema's canonical type-name vocabulary, shared by
                    # the JSONL and CSV readers (rugo/src/declared_type.hpp).
                    "rugo/src/declared_type.cpp",
                    # avro reader C++ sources (docs/AVRO_READER_DESIGN.md). Schema JSON
                    # is parsed with yyjson, whose single home is draken_native
                    # (resolved at load, as the draken bridge symbols are).
                    "rugo/src/avro/avro_schema.cpp",
                    "rugo/src/avro/avro_container.cpp",
                    "rugo/src/avro/avro_reader.cpp",
                    # Python edge of the avro reader (wrap_avro_column); rugo_native only.
                    "rugo/src/avro/_avro_column_wrap.cpp",
                    # avro writer C++ core (docs/AVRO_WRITER_DESIGN.md); rugo_native only —
                    # the engine never writes Avro (READ_AVRO is its only Avro surface).
                    "rugo/src/avro/avro_writer.cpp",
                    # orc reader C++ core (docs/ORC_READER_DESIGN.md). The Python edge reuses
                    # wrap_avro_column (the carrier is AvroColumn).
                    "rugo/src/orc/orc_reader.cpp",
                    # vortex metadata parser (docs/VORTEX_FORMAT_PROPOSAL.md §2).
                    "rugo/src/vortex/envelope.cpp",
                    "rugo/src/vortex/decode.cpp",
                    # puffin reader and its deletion vector decoder
                    # (docs/ICEBERG_V3_DELETION_VECTORS_DESIGN.md §4).
                    "rugo/src/puffin/puffin_reader.cpp",
                    "rugo/src/puffin/deletion_vector.cpp",
                    # libdeflate (third_party/libdeflate, upstream v1.26): raw DEFLATE
                    # inflate for Avro's `deflate` codec and gzip member inflate (with
                    # CRC32/ISIZE verification) for the parquet GZIP codec — ~2x faster
                    # than miniz tinfl, byte-identical (LIBDEFLATE_VERSION.txt).
                    # C sources, compiled as C by the mixed-extension path.
                    "third_party/libdeflate/lib/deflate_decompress.c",
                    "third_party/libdeflate/lib/gzip_decompress.c",
                    # raw DEFLATE compress: the Avro writer's `deflate` codec.
                    "third_party/libdeflate/lib/deflate_compress.c",
                    "third_party/libdeflate/lib/crc32.c",
                    "third_party/libdeflate/lib/utils.c",
                    "third_party/libdeflate/lib/arm/cpu_features.c",
                    "third_party/libdeflate/lib/x86/cpu_features.c",
                    # libbzip2 1.0.8 (third_party/bzip2, unmodified) as one TU with
                    # BZ_NO_STDIO set: Avro's `bzip2` codec (BZIP2_VERSION.txt).
                    "rugo/src/avro/_bzip2_lib.c",
                ]
                + get_parquet_vendor_sources()
                + get_lz4_vendor_sources()  # lz4.c: LZ4_RAW block decode (parquet codec 7)
                + get_zstd_compress_sources()
                + [s for s in get_text_writer_cast_sources()
                   if s not in {
                       "draken/core/vector_alloc.cpp",
                       "draken/simd/cpu_features.cpp",
                       "draken/simd/simd_env.cpp",
                       "src/cpp/simd_search.cpp",
                   }]
            ),
            include_dirs=(
                include_dirs
                + [
                    "rugo/src",
                    "rugo/src/parquet",
                    "rugo/src/jsonl/core",
                    "rugo/src/csv/core",
                    "third_party/yyjson/src",       # avro schema parsing (symbols from draken_native)
                    "third_party/libdeflate",       # libdeflate.h: avro deflate + parquet GZIP codecs
                    "third_party/bzip2",            # bzlib.h: avro bzip2 codec
                    "third_party/snappy",
                    "third_party/zstd",
                    "third_party/zstd/common",
                    "third_party/zstd/compress",
                    "third_party/lz4",              # lz4.h
                    "third_party/miniz",            # miniz_tinfl.h (JSONL / CSV gzip stream decoder)
                    # parquet_writer.pxi's VECTOR_FP16 branch -> core/fp16.h -> <fp16/fp16.h>.
                    # draken_native and _kernel_registry already carry this; every extension
                    # that touches core/fp16.h needs the same include.
                    "third_party/usearch/fp16/include",
                ]
            ),
            depends=[
                "draken/interop/value_format.hpp",
                "draken/logical_type.h",   # LogicalKind, via value_format.hpp
                "rugo/src/_text_render.hpp",
                "rugo/src/compression/stream_decompress.hpp",
                "rugo/src/jsonl/core/markers.hpp",
                "rugo/src/jsonl/core/parse_context.hpp",
                "rugo/src/jsonl/core/structural_scan.hpp",
                "rugo/src/jsonl/core/interpreter.hpp",
                "rugo/src/jsonl/core/value_parser.hpp",
                "rugo/src/jsonl/core/field_span.hpp",
                "rugo/src/jsonl/core/jsonl_reader.hpp",
                "rugo/src/jsonl/core/column_builder.hpp",
                "rugo/src/jsonl/_jsonl_column_wrap.hpp",
                "rugo/src/jsonl/core/fast_parsers.hpp",
                "rugo/src/jsonl/core/json_array_walker.hpp",
                "rugo/src/csv/core/csv_parse_context.hpp",
                "rugo/src/csv/core/csv_scan.hpp",
                "rugo/src/csv/core/csv_row_map.hpp",
                "rugo/src/csv/core/csv_column_builder.hpp",
                "rugo/src/csv/_csv_column_wrap.hpp",
                "rugo/src/parquet/column_materialize.hpp",
                "rugo/src/parquet/_parquet_column_wrap.hpp",
                "draken/vectors/_vector_bridge.h",
                "draken/core/string_slot.h",
                "draken/core/alloc.h",
                "draken/core/buffers.h",
                "draken/core/ipv4.h",
                "draken/core/iso_datetime.h",
                "draken/core/decimal_text.h",
                "rugo/src/declared_type.hpp",
                "rugo/src/declared_parse.hpp",
                "rugo/src/chunk_limit.hpp",
                "rugo/src/avro/avro_varint.hpp",
                "rugo/src/avro/avro_schema.hpp",
                "rugo/src/avro/avro_container.hpp",
                "rugo/src/avro/avro_reader.hpp",
                "rugo/src/avro/_avro_column_wrap.hpp",
                "rugo/src/avro/_avro_reader.pxi",
                "rugo/src/avro/avro_writer.hpp",
                "rugo/src/avro/_avro_writer.pxi",
                "rugo/src/orc/orc_proto.hpp",
                "rugo/src/orc/orc_rle.hpp",
                "rugo/src/orc/orc_reader.hpp",
                "rugo/src/orc/_orc_reader.pxi",
                "rugo/src/vortex/flatbuf.hpp",
                "rugo/src/vortex/envelope.hpp",
                "rugo/src/vortex/proto.hpp",
                "rugo/src/vortex/fastlanes.hpp",
                "rugo/src/vortex/decode.hpp",
                "rugo/src/vortex/vortex_reader.pxi",
                "rugo/src/vortex/_vortex_writer.hpp",
                "rugo/src/_alp_encode.hpp",
                "rugo/src/_fsst.hpp",
                "rugo/src/vortex/vortex_writer.pxi",
                "rugo/src/puffin/puffin_reader.hpp",
                "rugo/src/puffin/deletion_vector.hpp",
                "rugo/src/puffin/_puffin_reader.pxi",
                "third_party/mabel/zstd/mabel_zstd.hpp",
                # Generated from the same string as -DRUGO_PARQUET_CREATED_BY;
                # rewritten only on change (write_rugo_build_identity).
                "rugo/_build_identity.py",
            ],
            define_macros=[
                ("HAVE_SNAPPY", "1"),
                ("HAVE_ZSTD", "1"),
                ("ZSTD_STATIC_LINKING_ONLY", "1"),
                ("HAVE_CONFIG_H", "1"),
                ("RUGO_PARQUET_CREATED_BY", '"%s"' % parquet_created_by),
                # libdeflate's lib/arm/cpu_features.c opens /proc/self/auxv with
                # O_CLOEXEC, which glibc hides under strict -std=c11 (upstream builds
                # gnu99). Exposes it for the C TUs; g++ already predefines it for C++.
                ("_GNU_SOURCE", "1"),
            ],
            language="c++",
            extra_compile_args=CPP_FLAGS,
            extra_link_args=parquet_link_args + LD_EXTRA,
        ),
    ]


def skene_extensions():
    """The skene file-format extension (single-source, like draken/rugo above).

    Deliberately NOT part of rugo.rugo_native: skene and rugo are parallel and
    disjoint — neither imports the other (docs/SKENE_FILE_FORMAT_DESIGN.md).
    skene depends on draken alone; morsels cross the Python boundary through
    draken.morsels.morsel's cxx_to_morsel / morsel_to_cxx (capsule import, no
    link-time draken symbols).

    zstd and lz4 are both compiled in (same vendored copies as rugo — duplicate
    TUs across the two .so are benign: both codecs are stateless C, and each
    extension is self-contained exactly like skene's own libskene.a).
    """
    return [
        Extension(
            "skene.skene_native",
            sources=(
                [
                    "skene/src/skene_native.pyx",
                    "skene/src/checksum.cpp",
                    "skene/src/probe.cpp",
                    "skene/src/writer.cpp",
                    "skene/src/reader.cpp",
                    "skene/src/reader_v2.cpp",
                    "skene/src/reader_v3.cpp",
                    "skene/src/chunk_decode.cpp",
                    "skene/src/footer_common.cpp",
                    "skene/src/sketch.cpp",
                    "skene/src/staging.cpp",
                    "skene/src/patch.cpp",
                    "skene/src/migrate.cpp",
                    "skene/src/value_order.cpp",
                    "skene/src/statistics.cpp",
                    "skene/src/encoding.cpp",
                    "third_party/mabel/zstd/mabel_zstd.cpp",  # decodes kZstd sections
                    "skene/src/bloom.cpp",
                    "skene/src/file_io.cpp",
                    # One vector_alloc copy per extension — deliberate (globals are
                    # extension-local; owners carry their deleters so
                    # cross-extension frees are safe).
                    "draken/core/vector_alloc.cpp",
                    # v3's per-file sketch is draken's Vector.hash()
                    # (skene/src/sketch.cpp -> draken/ops/hash.h ->
                    # simd_hash_i64). Compiled in, as libskene.a does: this
                    # extension links without dynamic lookup, and these three
                    # TUs hold no process state (env reads and a CPU probe), so
                    # a per-extension copy is benign — the same argument as the
                    # duplicated codec TUs below.
                    "draken/simd/simd_hash.cpp",
                    "draken/simd/simd_env.cpp",
                    "draken/simd/cpu_features.cpp",
                ]
                + get_zstd_compress_sources()
                # lz4.c stays .c while the vendored zstd sources are .cpp;
                # setuptools picks the compiler per extension by suffix, so this
                # one TU is built as C and the rest as C++. lz4.h wraps its
                # declarations in extern "C", so skene's C++ callers link
                # against it unchanged (Encoding::kLz4, skene/src/encoding.cpp).
                + get_lz4_vendor_sources()
            ),
            include_dirs=(
                include_dirs
                + [
                    "skene/include",
                    "skene/src",
                    "third_party/zstd",
                    "third_party/zstd/common",
                    "third_party/zstd/compress",
                    "third_party/lz4",              # lz4.h
                ]
            ),
            depends=[
                "skene/include/skene/format.h",
                "skene/include/skene/reader.h",
                "skene/include/skene/writer.h",
                "skene/include/skene/probe.h",
                "skene/include/skene/status.h",
                "skene/include/skene/file_io.h",
                "skene/include/skene/checksum.h",
                "skene/include/skene/migrate.h",
                "skene/include/skene/patch.h",
                "skene/src/reader_v2.h",
                "skene/src/reader_v3.h",
                "skene/src/format_v2.h",
                "skene/src/chunk_decode.h",
                "skene/src/footer_common.h",
                "skene/src/sketch.h",
                "skene/src/staging.h",
                "skene/src/encoding.h",
                "skene/src/statistics.h",
                "skene/src/value_order.h",
                "skene/src/bloom.h",
                "draken/core/buffers.h",
                "draken/core/vector_alloc.h",
                "draken/core/vector_owner.h",
                "draken/core/string_slot.h",
                "draken/logical_type.h",
                "draken/morsels/cxx_morsel.h",
                "third_party/mabel/zstd/mabel_zstd.hpp",
            ],
            define_macros=[
                ("HAVE_ZSTD", "1"),
                ("ZSTD_STATIC_LINKING_ONLY", "1"),
            ],
            language="c++",
            extra_compile_args=CPP_FLAGS,
            extra_link_args=LD_EXTRA,
        ),
    ]


def tyran_extensions():
    """The tyran regex engine (docs/TYRAN_REGEX_ENGINE_DESIGN.md).

    tyran depends on nothing in opteryx or draken. Its compile half uses RE2's
    PARSER (pattern -> syntax tree) and nothing else of RE2: only the parser's
    translation units are listed, so no RE2 matcher (re2.cc, dfa.cc, nfa.cc,
    prog.cc, ...) is linked into this extension.
    """
    return [
        Extension(
            "tyran.tyran_native",
            sources=[
                "tyran/src/tyran_native.pyx",
                "tyran/src/program.cpp",
                "tyran/src/matcher.cpp",
                "tyran/src/compile.cpp",
                "third_party/re2/re2/parse.cc",
                "third_party/re2/re2/regexp.cc",
                "third_party/re2/re2/simplify.cc",
                "third_party/re2/re2/tostring.cc",
                "third_party/re2/re2/perl_groups.cc",
                "third_party/re2/re2/unicode_casefold.cc",
                "third_party/re2/re2/unicode_groups.cc",
                "third_party/re2/re2/stringpiece.cc",
                "third_party/re2/util/rune.cc",
                "third_party/re2/util/strutil.cc",
            ],
            include_dirs=["tyran/include", "third_party/re2"],
            depends=[
                "tyran/include/tyran/program.h",
                "tyran/include/tyran/matcher.h",
                "tyran/include/tyran/compile.h",
                "tyran/include/tyran/set_walk.h",
                "tyran/include/tyran/class_scan.h",
            ],
            language="c++",
            # Hidden: tyran compiles in its own copy of RE2's parser. Exported (Linux's
            # -fvisibility=default), its re2:: calls bound to whatever RE2 loaded first:
            # with pyarrow imported, an invalid pattern's error text ran pyarrow's
            # RegexpStatus::Text on tyran's data and aborted (CI run #971). Only
            # PyInit_tyran_native is exported (PyMODINIT_FUNC); nothing else loads from it.
            extra_compile_args=CPP_FLAGS + ([] if is_win() else ["-fvisibility=hidden", "-fvisibility-inlines-hidden"]),
            extra_link_args=LD_EXTRA,
        ),
    ]


# ---------------------------------------------------------------------------
# draken ABI stamp
#
# opteryx_core and rugo are two distributions that each bundle the
# SAME `draken/` package, to the SAME site-packages path. pip cannot see that:
# whichever installs LAST silently overwrites the others' copy. When the winner
# comes from a different tree state, the consumer's extensions are left bound to
# a draken they were never compiled against. That is how 0.9.56 shipped an
# `undefined symbol: draken_cast_uint_to_string` on every query while every
# pre-release signal was green (see dev/verify-wheel-imports.sh), and it is the
# leading suspect for a later SIGSEGV inside free().
#
# The stamp gives draken an identity, so that collision surfaces as an
# immediate, named ImportError naming both sides — instead of an undefined
# symbol at first query, or a fault much later. It does NOT prevent the overlay:
# nothing at this layer can. Honest and diagnosable, not fixed.
#
# WHAT IT MEASURES: a content hash of every draken header — the struct layouts,
# type enums and kernel declarations consumers compile against — plus the kernel
# registry's name table. The registry counts because opteryx resolves kernels by
# NAME at runtime (see opteryx/expression/casts.pyx), so a missing registry
# entry is an ABI break even when no header moved.
#
# It deliberately answers the WEAKER question "were these built from the same
# ABI surface?" rather than "are these two technically compatible?". A
# comment-only edit to a header changes the stamp. That bias is the point: the
# two wheels are ruled to release in lockstep from one tree state, so
# "different tree state" and "must not be mixed" are the same statement here.
# Over-sensitivity costs a rebuild; under-sensitivity costs a production outage.
# ---------------------------------------------------------------------------

_REPO_ROOT = os.path.dirname(os.path.abspath(__file__))

# Not a header, but its contents ARE the ABI: consumers look kernels up by name
# in this table at runtime.
DRAKEN_ABI_EXTRA_SOURCES = ("draken/ops/kernels/kernel_registry.cpp",)

# If any of these is absent we are not looking at a draken tree, and a hash over
# whatever remains would be a confident-looking answer to the wrong question.
DRAKEN_ABI_ANCHORS = (
    "draken/core/buffers.h",
    "draken/core/draken_capi.h",
    "draken/vectors/_vector_bridge.h",
    "draken/logical_type.h",
)


def _draken_abi_files():
    """Every file whose content defines the draken ABI, as sorted repo-relative paths."""
    found = []
    for dirpath, dirnames, filenames in os.walk(os.path.join(_REPO_ROOT, "draken")):
        dirnames[:] = [d for d in dirnames if d != "tests" and not d.startswith(".")]
        for name in filenames:
            if name.endswith((".h", ".hpp")):
                rel = os.path.relpath(os.path.join(dirpath, name), _REPO_ROOT)
                found.append(rel.replace(os.sep, "/"))
    found.extend(DRAKEN_ABI_EXTRA_SOURCES)
    return sorted(set(found))


def draken_abi_stamp():
    """Content hash of the draken ABI surface — 16 hex chars.

    Deterministic across machines: sorted repo-relative paths and raw bytes, so
    the same tree state always produces the same stamp.
    """
    files = _draken_abi_files()
    for anchor in DRAKEN_ABI_ANCHORS + DRAKEN_ABI_EXTRA_SOURCES:
        if anchor not in files:
            raise RuntimeError(
                f"draken ABI surface is incomplete: {anchor} was not found under "
                f"{_REPO_ROOT}. Refusing to stamp a partial tree — the stamp would "
                "look valid and mean nothing."
            )
    digest = hashlib.sha256()
    for rel in files:
        with open(os.path.join(_REPO_ROOT, rel), "rb") as handle:
            payload = handle.read()
        digest.update(rel.encode("utf-8"))
        digest.update(b"\0")
        digest.update(payload)
        digest.update(b"\0")
    return digest.hexdigest()[:16]


_DRAKEN_STAMP_MODULE = '''\
# GENERATED FILE — do not edit, do not commit.
#
# Written by build_common.write_draken_abi_modules() on every build. Identifies
# the draken ABI surface this copy of the draken package was built from, so a
# consumer can tell whether the draken it is importing is the one it was
# compiled against. See the "draken ABI stamp" section of build_common.py.

DRAKEN_ABI_STAMP = "@@STAMP@@"
'''


_CONSUMER_ABI_MODULE = '''\
# GENERATED FILE — do not edit, do not commit.
#
# Written by build_common.write_draken_abi_modules() on every build. Holds the
# draken ABI stamp `@@PKG@@` was compiled against, and the check that refuses to
# run against a different one. Both distributions that bundle draken
# (opteryx_core, rugo) get this same module from one template, so the
# check cannot drift between them.
#
# There is deliberately NO environment variable to skip this check: a draken
# that does not match is not a degraded configuration, it is a broken one.

REQUIRED_DRAKEN_ABI_STAMP = "@@STAMP@@"


def check_draken_abi() -> None:
    """Raise ImportError unless the installed draken is the one we were built against.

    Called at the top of @@PKG@@/__init__.py, before any extension that resolves
    draken symbols is imported.
    """
    import importlib.util

    draken_spec = importlib.util.find_spec("draken")
    if draken_spec is None:
        raise ImportError(
            "`@@PKG@@` requires the `draken` package, which is not installed. "
            "It normally ships inside this wheel; a missing draken means the "
            "installation is incomplete."
        )
    location = draken_spec.origin or "unknown location"

    stamp_spec = importlib.util.find_spec("draken._abi_stamp")
    if stamp_spec is None:
        raise ImportError(
            "The installed `draken` carries no ABI stamp, so it cannot be matched "
            "against the draken `@@PKG@@` was built with "
            f"({REQUIRED_DRAKEN_ABI_STAMP}).\\n"
            f"  installed draken: {location}\\n"
            "An unstamped draken predates this check, which means it comes from an "
            "older release of opteryx_core or rugo that overwrote this "
            "one. Reinstall all the draken-bundling distributions you use from the "
            "same release."
        )

    from draken._abi_stamp import DRAKEN_ABI_STAMP

    if DRAKEN_ABI_STAMP != REQUIRED_DRAKEN_ABI_STAMP:
        raise ImportError(
            "draken ABI mismatch — the installed `draken` is not the one "
            "`@@PKG@@` was built against.\\n"
            f"  `@@PKG@@` was built against draken ABI  {REQUIRED_DRAKEN_ABI_STAMP}\\n"
            f"  the installed draken carries      ABI  {DRAKEN_ABI_STAMP}\\n"
            f"  installed draken: {location}\\n"
            "opteryx_core and rugo each bundle their own copy of "
            "`draken` at this same path, so whichever was installed LAST wins — "
            "and the winner here is not the one `@@PKG@@` was compiled against. "
            "Continuing would fail on an undefined draken_* symbol, or crash "
            "later inside native code.\\n"
            "Fix: install the draken-bundling distributions you use from the same "
            "release (they are tagged and published together), or install only "
            "the one you need."
        )
'''


def write_draken_abi_modules(*consumer_packages):
    """Generate the draken stamp module and each consumer's matching check.

    Writes ``draken/_abi_stamp.py`` (what this draken IS) and, for every package
    named, ``<package>/_draken_abi.py`` (what that package REQUIRES). All come
    from the same computed stamp, so an in-tree build always agrees with itself
    and the check only ever fires across tree states — which is exactly the
    install-overlay case it exists to catch.

    EVERY draken-consuming package the wheel ships must be named, not just the
    one the distribution is named after: the opteryx_core wheel also ships
    ``rugo`` and ``skene``, and a bundled package without its generated module
    would fail to import at all. The generated module is keyed on the PACKAGE,
    so the copy of ``rugo/_draken_abi.py`` inside opteryx_core is byte-identical
    to the one in the standalone rugo wheel.

    Called explicitly by each setup.py; never at import time (see module
    docstring). Returns the stamp so the caller can log it.
    """
    stamp = draken_abi_stamp()

    with open(
        os.path.join(_REPO_ROOT, "draken", "_abi_stamp.py"), "w", encoding="utf-8"
    ) as handle:
        handle.write(_DRAKEN_STAMP_MODULE.replace("@@STAMP@@", stamp))

    for package in consumer_packages:
        content = _CONSUMER_ABI_MODULE.replace("@@STAMP@@", stamp).replace("@@PKG@@", package)
        with open(
            os.path.join(_REPO_ROOT, package, "_draken_abi.py"), "w", encoding="utf-8"
        ) as handle:
            handle.write(content)

    return stamp


# ---------------------------------------------------------------------------
# rugo writer identity
# ---------------------------------------------------------------------------
#
# rugo is compiled into two distributions that stamp DIFFERENT `created_by`
# text into the parquet footers they write:
#
#   opteryx_core wheel : "opteryx-rugo version <opteryx ver> (build <n>)"
#   standalone rugo    : "rugo version <rugo ver>"
#
# Both are correct, and `rugo.parquet_reader`'s sorting_columns trust gate
# matches either (it looks for the bare substring "rugo" — see
# rugo/src/parquet/metadata.cpp:IsTrustedRugoWriter). But `rugo.__version__`
# always reads rugo/__version__.py, so in the bundled case a consumer sees one
# number in Python and a different one in the file, with nothing tying them
# together. This module is the tie: it publishes the EXACT footer string, from
# the same value that becomes -DRUGO_PARQUET_CREATED_BY.

_RUGO_BUILD_IDENTITY_MODULE = '''\
# GENERATED FILE — do not edit, do not commit.
#
# Written by build_common.write_rugo_build_identity() on every build, from the
# SAME string that is compiled into the parquet writer as the
# RUGO_PARQUET_CREATED_BY macro. That is the whole point of this module: rugo
# ships inside two distributions which stamp different `created_by` text, and
# `rugo.__version__` alone cannot tell you which one is loaded.

#: Exact `created_by` string this build writes into every parquet footer.
RUGO_WRITER_ID = "@@CREATED_BY@@"

#: Distribution whose build produced this copy: "opteryx_core" or "rugo".
RUGO_DISTRIBUTION = "@@DISTRIBUTION@@"
'''

# Distributions that build rugo. A build that is neither is a packaging change
# nobody has thought through, not a value to pass through silently.
_RUGO_DISTRIBUTIONS = ("opteryx_core", "rugo")


def write_rugo_build_identity(created_by, distribution):
    """Generate ``rugo/_build_identity.py`` — the writer identity, readable from Python.

    ``created_by`` MUST be the identical string the caller passes to
    ``draken_rugo_extensions(parquet_created_by=...)``. Each setup.py binds it
    to a single local and hands that same local to both, so the generated module
    and the compiled macro cannot drift; ``tests/rugo/test_writer_identity.py``
    closes the loop by reading the string back out of a file rugo really wrote.

    Called explicitly by each setup.py; never at import time (see the module
    docstring). Returns the identity so the caller can log it.
    """
    if distribution not in _RUGO_DISTRIBUTIONS:
        raise ValueError(
            f"unknown rugo-building distribution {distribution!r}; expected one of "
            f"{', '.join(_RUGO_DISTRIBUTIONS)}. Refusing to stamp an identity that "
            "no consumer knows how to interpret."
        )

    # The sorting_columns trust gate in rugo/src/parquet/metadata.cpp accepts a
    # file only when its created_by starts as one of these. Any other stamp
    # would make rugo silently distrust its OWN files' sortedness claims — a
    # lost optimisation with no error anywhere. Catch it at build time.
    if not created_by.startswith(("opteryx-rugo version ", "rugo version ")):
        raise ValueError(
            f"parquet created_by {created_by!r} is not a form IsTrustedRugoWriter "
            "(rugo/src/parquet/metadata.cpp) accepts, so this build would refuse to "
            "trust the sortedness of files it wrote itself."
        )

    if '"' in created_by or "\\" in created_by:
        raise ValueError(
            f"parquet created_by {created_by!r} contains a quote or backslash; it "
            "is emitted both as a C string literal and as a Python one, and this "
            "generator does not escape."
        )

    content = _RUGO_BUILD_IDENTITY_MODULE.replace("@@CREATED_BY@@", created_by).replace(
        "@@DISTRIBUTION@@", distribution
    )
    # Written only when the content changes. rugo_native lists this file in its
    # `depends`, so a changed identity (version/build bump, other distribution)
    # makes an incremental `make c` recompile the extension with the new
    # -DRUGO_PARQUET_CREATED_BY — otherwise the module would move and the
    # compiled footer string would not. An unconditional write would instead
    # force a rugo_native rebuild on every build.
    path = os.path.join(_REPO_ROOT, "rugo", "_build_identity.py")
    if os.path.exists(path):
        with open(path, encoding="utf-8") as handle:
            if handle.read() == content:
                return created_by
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(content)

    return created_by
