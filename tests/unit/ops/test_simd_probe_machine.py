"""The SIMD probe reports the MACHINE, not the compiler flags.

cpu_architecture() (the `architecture` variable) asks the CPU we are running
on — CPUID/XGETBV on x86-64, getauxval + prctl on Linux AArch64, sysctl on
macOS, AT_HWCAP + vlenb on Linux RISC-V — so it can be cross-checked against
what the OS itself reports.
"""

import os
import platform
import subprocess
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

# our token -> /proc/cpuinfo flag (x86 "flags", AArch64 "Features")
X86_FLAGS = {
    "SSE4.2": "sse4_2", "POPCNT": "popcnt", "LZCNT": "abm", "MOVBE": "movbe",
    "F16C": "f16c", "FMA": "fma", "BMI1": "bmi1", "BMI2": "bmi2", "AVX2": "avx2",
    "AVX512F": "avx512f", "AVX512BW": "avx512bw", "AVX512VL": "avx512vl",
    "AVX512VPOPCNTDQ": "avx512_vpopcntdq",
}
ARM_FLAGS = {
    "NEON": "asimd", "AES": "aes", "PMULL": "pmull", "CRC32": "crc32", "LSE": "atomics",
    "DOTPROD": "asimddp", "I8MM": "i8mm", "BF16": "bf16", "SVE": "sve", "SVE2": "sve2",
    "SVE2_BITPERM": "svebitperm", "SME": "sme", "SME2": "sme2",
}
# our token -> macOS sysctl key
MAC_KEYS = {
    "AES": "FEAT_AES", "PMULL": "FEAT_PMULL", "CRC32": "FEAT_CRC32", "LSE": "FEAT_LSE",
    "DOTPROD": "FEAT_DotProd", "I8MM": "FEAT_I8MM", "BF16": "FEAT_BF16", "SVE": "FEAT_SVE",
    "SVE2": "FEAT_SVE2", "SME": "FEAT_SME", "SME2": "FEAT_SME2",
}


def _cpuinfo_flags(field):
    with open("/proc/cpuinfo") as f:
        for line in f:
            key, _, value = line.partition(":")
            if key.strip() == field:
                return set(value.split())
    raise AssertionError(f"/proc/cpuinfo has no '{field}' line")


def test_probe_reports_machine():
    from opteryx.compiled.simd_probe import check_env_or_abort
    from opteryx.compiled.simd_probe import cpu_architecture

    caps = cpu_architecture()
    assert len(caps) == len(set(caps)), caps
    arch = platform.machine().lower()
    system = platform.system()

    if arch in ("x86_64", "amd64"):
        assert "NEON" not in caps, caps
        if system == "Linux":
            flags = _cpuinfo_flags("flags")
            for token, flag in X86_FLAGS.items():
                assert (token in caps) == (flag in flags), (token, caps)
    elif arch in ("arm64", "aarch64"):
        assert "NEON" in caps, caps
        assert "AVX2" not in caps, caps  # never the build-flag lie on ARM
        if system == "Linux":
            flags = _cpuinfo_flags("Features")
            for token, flag in ARM_FLAGS.items():
                assert (token in caps) == (flag in flags), (token, caps)
        elif system == "Darwin":
            for token, key in MAC_KEYS.items():
                out = subprocess.run(
                    ["sysctl", "-n", f"hw.optional.arm.{key}"], capture_output=True, text=True
                )
                has = out.returncode == 0 and out.stdout.strip() == "1"
                assert (token in caps) == has, (token, caps)
        vl = [c for c in caps if c.startswith("SVE_VL")]
        assert len(vl) == (1 if "SVE" in caps and system == "Linux" else 0), caps
    elif arch.startswith("riscv"):
        assert ("RVV" in caps) == any(c.startswith("RVV_VL") for c in caps), caps

    # With no OPTERYX_FAIL_IF_* flags set this must be a no-op, not an abort.
    os.environ.pop("OPTERYX_FAIL_IF_NOT_AVX2", None)
    check_env_or_abort()


REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))

GUARD_DRIVER = """
#include "simd_env.h"
int main() { opteryx_check_simd_env_or_abort(); return 0; }
"""


def test_sve2_build_guard(tmp_path):
    """An OPTERYX_TARGET_SVE2 build's guard admits only SVE2 + bit-permute at VL=128 and aborts, saying why, elsewhere."""
    import shutil

    import pytest

    from opteryx.compiled.simd_probe import cpu_architecture

    if shutil.which("clang++") is None:
        pytest.skip("clang++ not available")
    driver = tmp_path / "guard.cpp"
    driver.write_text(GUARD_DRIVER)
    exe = tmp_path / "guard"
    simd = os.path.join(REPO_ROOT, "draken", "simd")
    build = subprocess.run(
        ["clang++", "-std=c++20", "-O1", "-DOPTERYX_SVE2_VL128_BUILD", f"-I{simd}",
         str(driver), os.path.join(simd, "simd_env.cpp"), "-o", str(exe)],
        capture_output=True, text=True,
    )
    assert build.returncode == 0, build.stderr

    run = subprocess.run([str(exe)], capture_output=True, text=True)
    caps = cpu_architecture()
    if "SVE2" in caps and "SVE2_BITPERM" in caps and "SVE_VL128" in caps:
        assert run.returncode == 0, run.stderr
    else:
        assert run.returncode != 0, run.stderr
        assert "requires SVE2 with bit-permute and 128-bit vectors" in run.stderr, run.stderr
        assert "Install the PyPI opteryx_core wheel" in run.stderr, run.stderr


def test_sve2_switch_only_on_linux_aarch64():
    """OPTERYX_TARGET_SVE2 is refused at build configuration anywhere but Linux aarch64."""
    env = dict(os.environ, OPTERYX_TARGET_SVE2="1")
    out = subprocess.run(
        [sys.executable, "-c", "import build_common as b; print(' '.join(b.PROBE_CPP_FLAGS)); print(' '.join(b.CPP_FLAGS))"],
        cwd=REPO_ROOT, env=env, capture_output=True, text=True,
    )
    if platform.system() == "Linux" and platform.machine().lower() in ("aarch64", "arm64"):
        assert out.returncode == 0, out.stderr
        probe, engine = out.stdout.splitlines()
        assert "-msve-vector-bits=128" in engine and "-march=armv9-a+aes+sve2-bitperm" in engine, engine
        assert "-DOPTERYX_SVE2_VL128_BUILD" in probe and "-march=armv9-a+aes" not in probe, probe
    else:
        assert out.returncode != 0, out.stdout
        assert "OPTERYX_TARGET_SVE2 is only valid for Linux aarch64 builds" in out.stderr, out.stderr


if __name__ == "__main__":
    import tempfile
    from pathlib import Path

    test_probe_reports_machine()
    with tempfile.TemporaryDirectory() as d:
        test_sve2_build_guard(Path(d))
    test_sve2_switch_only_on_linux_aarch64()
    print("✅ okay")
