# cython: language_level=3
# cython: nonecheck=False
# cython: cdivision=True
# cython: initializedcheck=False
# cython: infer_types=True
# cython: wraparound=False
# cython: boundscheck=False
# cython: optimize.use_switch=True
# cython: optimize.unpack_method_calls=True

cdef extern from "simd_env.h":
    void opteryx_check_simd_env_or_abort()
    int opteryx_cpu_supports_avx2()
    int opteryx_cpu_supports_neon()
    int opteryx_cpu_features(const char** out, int cap)

def check_env_or_abort():
    """Call into the native shim which will abort the process if
    OPTERYX_FAIL_IF_NOT_* is set and the CPU doesn't support the feature.
    """
    opteryx_check_simd_env_or_abort()

def cpu_supports_avx2() -> bool:
    return bool(opteryx_cpu_supports_avx2())

def cpu_supports_neon() -> bool:
    return bool(opteryx_cpu_supports_neon())



def cpu_architecture() -> list:
    """ISA extensions of the machine we are running on, e.g. NEON, SVE2, SVE_VL128, AVX2."""
    cdef const char* names[32]
    cdef int n = opteryx_cpu_features(names, 32)
    if n > 32:
        raise RuntimeError(f"CPU probe reported {n} features; cpu_architecture holds 32")
    return [names[i].decode("ascii") for i in range(n)]
