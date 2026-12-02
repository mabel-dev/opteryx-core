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
    "SME": "sme", "SME2": "sme2",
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


if __name__ == "__main__":
    test_probe_reports_machine()
    print("✅ okay")
