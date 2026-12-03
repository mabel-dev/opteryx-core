#include "simd_env.h"
#include "cpu_features.h"

#include <cstdint>
#include <cstdlib>
#include <cstdio>
#include <cstring>

static bool env_bool(const char* name) {
    const char* v = std::getenv(name);
    return v != nullptr && v[0] != '\0';
}

// ---------------------------------------------------------------------------
// Machine probe — what the CPU we are RUNNING ON supports.
//
// cpu_features.h's cpu_supports_*() are deliberately compile-time (they
// report what the BUILD targets; hot-path dispatch is resolved at compile
// time and must stay that way). That is the wrong question for this file:
// the guard and cpu_architecture() exist to tell a user what this machine
// can do — whether this wheel can run here (a Haswell-built wheel on a
// pre-2013 x86 dies with a bare SIGILL unless the guard fires first) and
// which ISA extensions are on the table for optimisation work. Import-time
// only; never on a hot path.
//
// Sources: CPUID + XGETBV on x86-64, getauxval(AT_HWCAP/AT_HWCAP2) + prctl on
// Linux AArch64, sysctl hw.optional.arm.FEAT_* on macOS, AT_HWCAP + vlenb on
// Linux RISC-V.
// ---------------------------------------------------------------------------

namespace {

constexpr int kMaxFeatures = 32;

struct FeatureList {
    const char* names[kMaxFeatures];
    int count = 0;
    void add(const char* name) {
        if (count == kMaxFeatures) {
            std::fprintf(stderr, "opteryx cpu probe: more than %d features — raise kMaxFeatures\n", kMaxFeatures);
            std::abort();
        }
        names[count++] = name;
    }
};

// Vector-length token ("SVE_VL128", "RVV_VL256"). VL is a power of two in
// [128, 65536] bits by the SVE and V specs; anything else is a probe bug.
[[maybe_unused]] const char* vl_token(const char* prefix, unsigned bits) {
    static const unsigned widths[] = {128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536};
    static const char* sve[] = {"SVE_VL128", "SVE_VL256", "SVE_VL512", "SVE_VL1024", "SVE_VL2048"};
    static const char* rvv[] = {"RVV_VL128", "RVV_VL256", "RVV_VL512", "RVV_VL1024", "RVV_VL2048",
                                "RVV_VL4096", "RVV_VL8192", "RVV_VL16384", "RVV_VL32768", "RVV_VL65536"};
    const bool is_sve = prefix[0] == 'S';
    const int limit = is_sve ? 5 : 10;
    for (int i = 0; i < limit; ++i)
        if (widths[i] == bits) return is_sve ? sve[i] : rvv[i];
    std::fprintf(stderr, "opteryx cpu probe: impossible %s vector length %u bits\n", prefix, bits);
    std::abort();
}

}  // namespace

// ---- x86-64 ----------------------------------------------------------------
#if defined(__x86_64__) || defined(_M_X64)
#include <cpuid.h>

namespace {

struct X86Features {
    bool sse42 = false, popcnt = false, lzcnt = false, movbe = false, f16c = false;
    bool fma = false, bmi1 = false, bmi2 = false, avx2 = false;
    bool avx512f = false, avx512bw = false, avx512vl = false, avx512vpopcntdq = false;
};

X86Features probe_x86() {
    X86Features f;
    unsigned a, b, c, d;
    if (!__get_cpuid(1, &a, &b, &c, &d)) return f;
    const unsigned ecx1 = c;
    f.sse42  = ecx1 & (1u << 20);
    f.popcnt = ecx1 & (1u << 23);
    f.movbe  = ecx1 & (1u << 22);

    // AVX-family features are only usable if the OS saves the YMM/ZMM state.
    uint64_t xcr0 = 0;
    if (ecx1 & (1u << 27)) {  // OSXSAVE
        uint32_t lo, hi;
        __asm__ volatile("xgetbv" : "=a"(lo), "=d"(hi) : "c"(0));
        xcr0 = (static_cast<uint64_t>(hi) << 32) | lo;
    }
    const bool os_avx    = (xcr0 & 0x6) == 0x6;     // XMM + YMM
    const bool os_avx512 = (xcr0 & 0xE6) == 0xE6;   // + opmask, ZMM_Hi256, Hi16_ZMM
    const bool avx = os_avx && (ecx1 & (1u << 28));

    f.fma  = avx && (ecx1 & (1u << 12));
    f.f16c = avx && (ecx1 & (1u << 29));

    if (__get_cpuid_count(7, 0, &a, &b, &c, &d)) {
        f.bmi1     = b & (1u << 3);
        f.bmi2     = b & (1u << 8);
        f.avx2     = avx && (b & (1u << 5));
        f.avx512f  = os_avx512 && (b & (1u << 16));
        f.avx512bw = f.avx512f && (b & (1u << 30));
        f.avx512vl = f.avx512f && (b & (1u << 31));
        f.avx512vpopcntdq = f.avx512f && (c & (1u << 14));
    }
    if (__get_cpuid(0x80000001, &a, &b, &c, &d))
        f.lzcnt = c & (1u << 5);  // ABM
    return f;
}

const X86Features& x86() {
    static const X86Features probed = probe_x86();
    return probed;
}

void collect(FeatureList& out) {
    const X86Features& f = x86();
    // The -march=haswell floor first, then the next tier up.
    if (f.sse42)  out.add("SSE4.2");
    if (f.popcnt) out.add("POPCNT");
    if (f.lzcnt)  out.add("LZCNT");
    if (f.movbe)  out.add("MOVBE");
    if (f.f16c)   out.add("F16C");
    if (f.fma)    out.add("FMA");
    if (f.bmi1)   out.add("BMI1");
    if (f.bmi2)   out.add("BMI2");
    if (f.avx2)   out.add("AVX2");
    if (f.avx512f)  out.add("AVX512F");
    if (f.avx512bw) out.add("AVX512BW");
    if (f.avx512vl) out.add("AVX512VL");
    if (f.avx512vpopcntdq) out.add("AVX512VPOPCNTDQ");
}

}  // namespace

// ---- Linux AArch64 ---------------------------------------------------------
#elif defined(__aarch64__) && defined(__linux__)
#include <sys/auxv.h>
#include <sys/prctl.h>

namespace {

// Kernel uapi ABI values (arch/arm64/include/uapi/asm/hwcap.h, prctl.h).
// Spelled out because manylinux_2_34's headers predate SME; where the system
// header does define one, it must agree.
constexpr unsigned long kHwcapAsimd   = 1UL << 1;
constexpr unsigned long kHwcapAes     = 1UL << 3;
constexpr unsigned long kHwcapPmull   = 1UL << 4;
constexpr unsigned long kHwcapCrc32   = 1UL << 7;
constexpr unsigned long kHwcapAtomics = 1UL << 8;
constexpr unsigned long kHwcapAsimdDp = 1UL << 20;
constexpr unsigned long kHwcapSve     = 1UL << 22;
constexpr unsigned long kHwcap2Sve2   = 1UL << 1;
constexpr unsigned long kHwcap2SveBitperm = 1UL << 4;
constexpr unsigned long kHwcap2I8mm   = 1UL << 13;
constexpr unsigned long kHwcap2Bf16   = 1UL << 14;
constexpr unsigned long kHwcap2Sme    = 1UL << 23;
constexpr unsigned long kHwcap2Sme2   = 1UL << 37;
constexpr int kPrSveGetVl = 51;
constexpr int kPrSveVlLenMask = 0xffff;

#ifdef HWCAP_SVE
static_assert(HWCAP_SVE == kHwcapSve, "HWCAP_SVE ABI mismatch");
#endif
#ifdef HWCAP2_SVE2
static_assert(HWCAP2_SVE2 == kHwcap2Sve2, "HWCAP2_SVE2 ABI mismatch");
#endif
#ifdef HWCAP2_SVEBITPERM
static_assert(HWCAP2_SVEBITPERM == kHwcap2SveBitperm, "HWCAP2_SVEBITPERM ABI mismatch");
#endif
#ifdef HWCAP2_SME
static_assert(HWCAP2_SME == kHwcap2Sme, "HWCAP2_SME ABI mismatch");
#endif
#ifdef HWCAP2_SME2
static_assert(HWCAP2_SME2 == kHwcap2Sme2, "HWCAP2_SME2 ABI mismatch");
#endif
#ifdef PR_SVE_GET_VL
static_assert(PR_SVE_GET_VL == kPrSveGetVl, "PR_SVE_GET_VL ABI mismatch");
#endif

void collect(FeatureList& out) {
    const unsigned long hw  = getauxval(AT_HWCAP);
    const unsigned long hw2 = getauxval(AT_HWCAP2);
    if (hw & kHwcapAsimd)   out.add("NEON");
    if (hw & kHwcapAes)     out.add("AES");
    if (hw & kHwcapPmull)   out.add("PMULL");
    if (hw & kHwcapCrc32)   out.add("CRC32");
    if (hw & kHwcapAtomics) out.add("LSE");
    if (hw & kHwcapAsimdDp) out.add("DOTPROD");
    if (hw2 & kHwcap2I8mm)  out.add("I8MM");
    if (hw2 & kHwcap2Bf16)  out.add("BF16");
    if (hw & kHwcapSve) {
        out.add("SVE");
        if (hw2 & kHwcap2Sve2) out.add("SVE2");
        if (hw2 & kHwcap2SveBitperm) out.add("SVE2_BITPERM");
        const int vl = prctl(kPrSveGetVl, 0, 0, 0, 0);
        if (vl < 0) {
            std::fprintf(stderr, "opteryx cpu probe: HWCAP reports SVE but PR_SVE_GET_VL failed\n");
            std::abort();
        }
        out.add(vl_token("SVE", static_cast<unsigned>(vl & kPrSveVlLenMask) * 8u));
    }
    if (hw2 & kHwcap2Sme)  out.add("SME");
    if (hw2 & kHwcap2Sme2) out.add("SME2");
}

}  // namespace

// ---- macOS AArch64 (Apple Silicon) -----------------------------------------
#elif defined(__aarch64__) && defined(__APPLE__)
#include <sys/sysctl.h>

namespace {

// A key the running macOS does not know is a feature it does not expose.
bool sysctl_flag(const char* name) {
    int v = 0;
    size_t len = sizeof(v);
    return sysctlbyname(name, &v, &len, nullptr, 0) == 0 && v != 0;
}

void collect(FeatureList& out) {
    out.add("NEON");  // architectural on AArch64
    if (sysctl_flag("hw.optional.arm.FEAT_AES"))     out.add("AES");
    if (sysctl_flag("hw.optional.arm.FEAT_PMULL"))   out.add("PMULL");
    if (sysctl_flag("hw.optional.arm.FEAT_CRC32"))   out.add("CRC32");
    if (sysctl_flag("hw.optional.arm.FEAT_LSE"))     out.add("LSE");
    if (sysctl_flag("hw.optional.arm.FEAT_DotProd")) out.add("DOTPROD");
    if (sysctl_flag("hw.optional.arm.FEAT_I8MM"))    out.add("I8MM");
    if (sysctl_flag("hw.optional.arm.FEAT_BF16"))    out.add("BF16");
    if (sysctl_flag("hw.optional.arm.FEAT_SVE"))     out.add("SVE");
    if (sysctl_flag("hw.optional.arm.FEAT_SVE2"))    out.add("SVE2");
    if (sysctl_flag("hw.optional.arm.FEAT_SME"))     out.add("SME");
    if (sysctl_flag("hw.optional.arm.FEAT_SME2"))    out.add("SME2");
}

}  // namespace

// ---- Linux RISC-V ----------------------------------------------------------
#elif defined(__riscv) && defined(__linux__)
#include <sys/auxv.h>

namespace {

constexpr unsigned long kHwcapRvv = 1UL << ('V' - 'A');

void collect(FeatureList& out) {
    if (!(getauxval(AT_HWCAP) & kHwcapRvv)) return;
    out.add("RVV");
#if defined(__riscv_vector)
    unsigned long vlenb;
    __asm__ volatile("csrr %0, vlenb" : "=r"(vlenb));
    out.add(vl_token("RVV", static_cast<unsigned>(vlenb * 8u)));
#endif
}

}  // namespace

#else
#error "opteryx cpu probe: no machine feature probe for this platform"
#endif

void opteryx_check_simd_env_or_abort() {
#if defined(OPTERYX_SVE2_VL128_BUILD)
    // Built with -msve-vector-bits=128 +sve2-bitperm: SVE2 or bit-permute (optional in Armv9)
    // missing is SIGILL, any other VL is wrong answers.
    FeatureList list;
    collect(list);
    bool sve2 = false, bitperm = false, vl128 = false;
    for (int i = 0; i < list.count; ++i) {
        sve2    = sve2    || std::strcmp(list.names[i], "SVE2") == 0;
        bitperm = bitperm || std::strcmp(list.names[i], "SVE2_BITPERM") == 0;
        vl128   = vl128   || std::strcmp(list.names[i], "SVE_VL128") == 0;
    }
    if (!(sve2 && bitperm && vl128)) {
        std::fprintf(stderr,
            "This opteryx_core wheel is the Artifact Registry fleet build: it requires "
            "SVE2 with bit-permute and 128-bit vectors (e.g. Google Axion / Neoverse N2/N3). This CPU reports:");
        for (int i = 0; i < list.count; ++i) std::fprintf(stderr, " %s", list.names[i]);
        std::fprintf(stderr, "\nInstall the PyPI opteryx_core wheel on this machine instead.\n");
        std::abort();
    }
#endif
    if (env_bool("OPTERYX_FAIL_IF_NOT_AVX2")) {
#if defined(__x86_64__) || defined(_M_X64)
        const bool has_avx2 = x86().avx2;
#else
        const bool has_avx2 = false;
#endif
        if (!has_avx2) {
            std::fprintf(stderr,
                "OPTERYX_FAIL_IF_NOT_AVX2 is set but this CPU does not support "
                "AVX2 (build targets %s). This wheel requires an AVX2-capable "
                "x86-64 CPU (Haswell/2013 or later).\n",
                cpu_supports_avx2() ? "AVX2" : "no AVX2");
            std::abort();
        }
    }
}

int opteryx_cpu_features(const char** out, int cap) {
    FeatureList list;
    collect(list);
    for (int i = 0; i < list.count && i < cap; ++i) out[i] = list.names[i];
    return list.count;
}

int opteryx_cpu_supports_avx2() {
#if defined(__x86_64__) || defined(_M_X64)
    return x86().avx2 ? 1 : 0;
#else
    return 0;
#endif
}

// NEON is architectural on AArch64, so the compile-time answer IS the machine answer.
int opteryx_cpu_supports_neon() { return cpu_supports_neon() ? 1 : 0; }
